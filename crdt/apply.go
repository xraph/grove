package crdt

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// ApplyChange folds one ChangeRecord into a field's local state and returns
// the merged result. It is the canonical op-application seam: transports,
// stores and downstream systems (e.g. fabriq's document plane) fold update
// logs through it so every replica applies an op identically.
//
// Application is type-aware:
//
//   - a change carrying State (a full FieldState) merges state-based;
//   - counter changes fold CounterDelta as that node's delta snapshot;
//   - set changes fold SetOp (adds tag entries; removes mark observed tags —
//     exact when the op names Tags, otherwise every local tag older than the
//     op's HLC, the legacy observed-remove approximation);
//   - list changes fold ListOp (insert/delete/move); deletes for unseen node
//     ids are kept as tombstones so late-arriving inserts stay deleted. A
//     delete or move without a node id, a move onto its own new id, and a
//     node placed after itself are errors;
//   - text changes fold TextOp (insert/delete/format);
//   - lww and document changes fold Value (document values are {path, value}
//     path writes, or path deletes when the record is tombstoned; a delete
//     takes the path and everything under it that is older than the delete).
//
// Changes give one result in whatever order they arrive, and a repeat changes
// nothing, with two exceptions. A text op needs the insert it refers to. A set
// remove with nil Tags looks at what has arrived so far, so a device that
// observed no add must send an empty, non-nil Tags instead.
//
// local may be nil (first op for the field). The change is never mutated.
func ApplyChange(engine *MergeEngine, local *FieldState, c *ChangeRecord) (*FieldState, error) {
	if c == nil {
		return nil, fmt.Errorf("crdt: apply nil change")
	}
	if engine == nil {
		engine = NewMergeEngine()
	}
	if !ValidCRDTType(string(c.CRDTType)) {
		return nil, fmt.Errorf("crdt: apply unknown type: %s", c.CRDTType)
	}
	if err := c.checkDepth(); err != nil {
		return nil, err
	}
	if local != nil && local.Type != c.CRDTType {
		return nil, fmt.Errorf("crdt: cannot apply %s change onto %s field", c.CRDTType, local.Type)
	}

	// Full-state carrier: pure state-based merge.
	if c.State != nil {
		if c.State.Type != c.CRDTType {
			return nil, fmt.Errorf("crdt: change type %s carries %s state", c.CRDTType, c.State.Type)
		}
		return engine.MergeField(local, c.State)
	}

	switch c.CRDTType {
	case TypeLWW:
		remote := &FieldState{Type: TypeLWW, HLC: c.HLC, NodeID: c.NodeID, Value: c.Value}
		return engine.MergeField(local, remote)

	case TypeCounter:
		if c.CounterDelta == nil {
			return nil, fmt.Errorf("crdt: counter change missing counter_delta")
		}
		cs := NewPNCounterState()
		cs.Increments[c.NodeID] = c.CounterDelta.Increment
		cs.Decrements[c.NodeID] = c.CounterDelta.Decrement
		remote := &FieldState{Type: TypeCounter, HLC: c.HLC, NodeID: c.NodeID, CounterState: cs}
		return engine.MergeField(local, remote)

	case TypeSet:
		if c.SetOp == nil {
			return nil, fmt.Errorf("crdt: set change missing set_op")
		}
		remote, err := setOpState(local, c)
		if err != nil {
			return nil, err
		}
		return engine.MergeField(local, remote)

	case TypeList:
		remote, err := listOpState(c)
		if err != nil {
			return nil, err
		}
		return engine.MergeField(local, remote)

	case TypeText:
		if c.TextOp == nil {
			return nil, fmt.Errorf("crdt: text change missing text_op")
		}
		txt := TextFromFieldState(local)
		if txt == nil {
			txt = NewTextState()
		}
		if err := txt.Apply(c.TextOp, c.NodeID, c.HLC); err != nil {
			return nil, err
		}
		// Deliberately NOT ToFieldState: that would re-materialize and
		// JSON-marshal the whole visible text per applied op — O(doc) per
		// keystroke, O(n²) folding a log. Readers resolve via TextState.
		hlc, nodeID := pickNewer(local, c)
		return &FieldState{Type: TypeText, HLC: hlc, NodeID: nodeID, TextState: txt}, nil

	default: // TypeDocument
		return applyDocumentChange(engine, local, c)
	}
}

// setOpState builds the one-op remote OR-Set state for a set change.
func setOpState(local *FieldState, c *ChangeRecord) (*FieldState, error) {
	var raw []json.RawMessage
	if len(c.SetOp.Elements) > 0 {
		if err := json.Unmarshal(c.SetOp.Elements, &raw); err != nil {
			return nil, fmt.Errorf("crdt: set_op elements: %w", err)
		}
	}
	elements := make([]string, len(raw))
	for i, el := range raw {
		key, err := canonicalElementKey(el)
		if err != nil {
			return nil, fmt.Errorf("crdt: set_op element %d: %w", i, err)
		}
		elements[i] = key
	}

	remote := NewORSetState()
	switch c.SetOp.Op {
	case SetOpAdd:
		tag := Tag{NodeID: c.NodeID, HLC: c.HLC}
		for _, el := range elements {
			remote.Entries[el] = []Tag{tag}
		}

	case SetOpRemove:
		if c.SetOp.Tags != nil {
			// Exact observed-remove: the op names the tags it saw, scoped
			// to the elements it removes (a multi-element add shares one
			// tag; scoping keeps siblings alive).
			for _, el := range elements {
				for _, tag := range c.SetOp.Tags {
					remote.Removed[removedKey(el, tag)] = true
				}
			}
		} else {
			// Legacy remove (no tags on the wire): remove every local tag
			// for these elements that is older than the remove itself.
			// Concurrent-or-newer adds survive (add-wins).
			localSet := SetFromFieldState(local)
			if localSet != nil {
				for _, el := range elements {
					for _, tag := range localSet.Entries[el] {
						if c.HLC.After(tag.HLC) {
							remote.Removed[removedKey(el, tag)] = true
						}
					}
				}
			}
		}

	default:
		return nil, fmt.Errorf("crdt: unknown set op %q", c.SetOp.Op)
	}
	return remote.ToFieldState(c.HLC, c.NodeID), nil
}

// canonicalElementKey re-encodes an element as it arrived on the wire into
// the key ORSetState.Add would use for the same value (json.Marshal: sorted
// object fields, <, > and & escaped), so one value never splits across two
// keys depending on who serialized it. Numbers keep their literal text, so
// large integers are not rounded through float64.
func canonicalElementKey(raw json.RawMessage) (string, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return "", err
	}
	return marshalElement(v)
}

// listOpState builds the one-op remote RGA state for a list change. It refuses
// an op that would create a node with the zero id, which is also the id of the
// list head, or a node that is its own parent, and a move whose new node would
// take the id it deletes.
func listOpState(c *ChangeRecord) (*FieldState, error) {
	op := c.ListOp
	if op == nil {
		return nil, fmt.Errorf("crdt: list change missing list_op")
	}
	remote := NewRGAListState()
	insert := func(id HLC) error {
		if id.IsZero() {
			return fmt.Errorf("crdt: list %s missing hlc", op.Op)
		}
		if id == op.ParentID {
			return fmt.Errorf("crdt: list %s cannot follow itself", op.Op)
		}
		remote.Nodes[rgaNodeKey(id)] = &RGANode{
			ID:       id,
			NodeID:   c.NodeID,
			ParentID: op.ParentID,
			Value:    op.Value,
		}
		return nil
	}
	remove := func() error {
		if op.NodeID.IsZero() {
			return fmt.Errorf("crdt: list %s missing node_id", op.Op)
		}
		remote.Nodes[rgaNodeKey(op.NodeID)] = rgaPlaceholder(op.NodeID)
		return nil
	}

	var err error
	switch op.Op {
	case ListOpInsert:
		id := op.NodeID
		if id.IsZero() {
			id = c.HLC
		}
		err = insert(id)

	case ListOpDelete:
		// Keep the tombstone even when the insert hasn't arrived yet.
		// MergeList keeps the late insert deleted and takes its position,
		// so items inserted after it stay where they belong.
		err = remove()

	case ListOpMove:
		// Move = tombstone the old id + re-insert the value under the new
		// parent with the op's HLC as the new id.
		if err = remove(); err != nil {
			break
		}
		if op.NodeID == c.HLC {
			err = fmt.Errorf("crdt: list move cannot replace itself")
			break
		}
		err = insert(c.HLC)

	default:
		err = fmt.Errorf("crdt: unknown list op %q", op.Op)
	}
	if err != nil {
		return nil, err
	}
	return remote.ToFieldState(c.HLC, c.NodeID), nil
}

// documentPathOp is the {path, value} payload document changes carry.
type documentPathOp struct {
	Path  string          `json:"path"`
	Value json.RawMessage `json:"value"`
}

// applyDocumentChange folds a document path write or path delete.
func applyDocumentChange(engine *MergeEngine, local *FieldState, c *ChangeRecord) (*FieldState, error) {
	if len(c.Value) == 0 {
		return nil, fmt.Errorf("crdt: document change missing value")
	}
	var op documentPathOp
	if err := json.Unmarshal(c.Value, &op); err != nil {
		return nil, fmt.Errorf("crdt: document change value: %w", err)
	}
	if op.Path == "" {
		return nil, fmt.Errorf("crdt: document change missing path")
	}

	remote := NewDocumentCRDTState()
	if c.Tombstone {
		remote.DeleteFieldAt(op.Path, c.HLC)
	} else {
		remote.SetFieldState(op.Path, &FieldState{
			Type:   TypeLWW,
			HLC:    c.HLC,
			NodeID: c.NodeID,
			Value:  op.Value,
		})
	}
	return engine.MergeField(local, remote.ToFieldState(c.HLC, c.NodeID))
}

// pickNewer returns the HLC/node pair of whichever of local state or the
// incoming change is newer — the merged field's authorship stamp.
func pickNewer(local *FieldState, c *ChangeRecord) (hlc HLC, nodeID string) {
	if local != nil && local.HLC.After(c.HLC) {
		return local.HLC, local.NodeID
	}
	return c.HLC, c.NodeID
}

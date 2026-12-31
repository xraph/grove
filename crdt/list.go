package crdt

import (
	"encoding/json"
	"sort"
)

// RGANode is a single element in the RGA (Replicated Growable Array).
// Each node has a unique ID (NodeID + HLC), an optional parent reference
// for causal ordering, and a tombstone flag for deletions.
type RGANode struct {
	// ID uniquely identifies this node in the list.
	ID HLC `json:"id"`
	// NodeID is the node that created this element.
	NodeID string `json:"node_id"`
	// ParentID references the node after which this element was inserted.
	// Zero HLC means this is inserted at the head of the list.
	ParentID HLC `json:"parent_id"`
	// Value is the JSON-encoded element value.
	Value json.RawMessage `json:"value"`
	// Tombstone marks this node as deleted.
	Tombstone bool `json:"tombstone,omitempty"`
}

// RGAListState holds the full state of an RGA list.
type RGAListState struct {
	// Nodes stores all nodes (including tombstoned) keyed by their ID string.
	Nodes map[string]*RGANode `json:"nodes"`
	// Order caches the sorted node ID keys for iteration.
	// Recomputed on merge; not persisted.
	order []string `json:"-"`
}

// UnmarshalJSON implements json.Unmarshaler. Every state from a peer or from
// the shadow table comes through here, so this is where nodes that nothing
// can use are left behind: a null, and a node with the zero id. That id is the
// head's own, so nothing could delete the node or follow it, and older clients
// hang on it. A missing nodes map reads as an empty one, and a value nested too
// deep as null, so that the nodes after it keep their place.
//
// A node under another key than its id's moves to that one, where edits look
// for it. Older versions never come back from two nodes with one id, so those
// merge as two copies of it do.
func (l *RGAListState) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return nil
	}
	var raw struct {
		Nodes map[string]*RGANode `json:"nodes"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*l = *NewRGAListState()
	var misplaced []string
	for key, node := range raw.Nodes {
		if node != nil {
			node.Value = shallowValue(node.Value)
		}
		switch {
		case node == nil || node.ID.IsZero():
		case key == rgaNodeKey(node.ID):
			l.Nodes[key] = node
		default:
			misplaced = append(misplaced, key)
		}
	}
	sort.Strings(misplaced) // the first of two copies gives the value
	for _, key := range misplaced {
		l.mergeNode(rgaNodeKey(raw.Nodes[key].ID), raw.Nodes[key])
	}
	return nil
}

// NewRGAListState creates an empty RGA list.
func NewRGAListState() *RGAListState {
	return &RGAListState{
		Nodes: make(map[string]*RGANode),
	}
}

// rgaNodeKey returns a deterministic string key for an RGA node ID.
func rgaNodeKey(id HLC) string {
	return id.String()
}

// Insert adds a new element after the given parentID.
// If parentID is zero, the element is prepended to the list.
func (l *RGAListState) Insert(value any, parentID HLC, nodeID string, clock HLC) error {
	raw, err := marshalValue(value)
	if err != nil {
		return err
	}
	node := &RGANode{
		ID:       clock,
		NodeID:   nodeID,
		ParentID: parentID,
		Value:    raw,
	}
	if l.Nodes == nil {
		l.Nodes = make(map[string]*RGANode)
	}
	l.Nodes[rgaNodeKey(clock)] = node
	l.order = nil // Invalidate cache.
	return nil
}

// Delete marks the node with the given ID as tombstoned. The order cache
// stays valid: tombstones remain traversal anchors and are filtered on read.
func (l *RGAListState) Delete(id HLC) {
	key := rgaNodeKey(id)
	if node := l.Nodes[key]; node != nil {
		node.Tombstone = true
	}
}

// Move moves an element to a new position after the given parentID.
// Implemented as tombstone + re-insert with new ID.
func (l *RGAListState) Move(id, newParentID HLC, nodeID string, clock HLC) {
	key := rgaNodeKey(id)
	if node := l.Nodes[key]; node != nil {
		// Tombstone old position.
		node.Tombstone = true
		// Re-insert at new position with same value but new ID.
		newNode := &RGANode{
			ID:       clock,
			NodeID:   nodeID,
			ParentID: newParentID,
			Value:    node.Value,
		}
		l.Nodes[rgaNodeKey(clock)] = newNode
	}
	l.order = nil
}

// Elements returns the visible (non-tombstoned) elements in order.
func (l *RGAListState) Elements() []json.RawMessage {
	ordered := l.sortedNodes()
	var result []json.RawMessage
	for _, node := range ordered {
		if !node.Tombstone {
			result = append(result, node.Value)
		}
	}
	return result
}

// Len returns the number of visible (non-tombstoned) elements.
func (l *RGAListState) Len() int {
	count := 0
	for _, node := range l.Nodes {
		if node != nil && !node.Tombstone {
			count++
		}
	}
	return count
}

// NodeIDs returns the IDs of visible elements in order.
// Useful for addressing specific positions.
func (l *RGAListState) NodeIDs() []HLC {
	ordered := l.sortedNodes()
	var result []HLC
	for _, node := range ordered {
		if !node.Tombstone {
			result = append(result, node.ID)
		}
	}
	return result
}

// sortedNodes returns all nodes sorted by the RGA ordering algorithm.
// RGA ordering: nodes are sorted topologically by parent chains, with
// siblings (same parent) sorted by HLC descending (newer inserts first
// among concurrent operations at the same position). A node that cannot be
// reached from the head, because its parent has not arrived or because it is
// its own ancestor, is left out.
//
// The traversal is cached in l.order (node keys) and reused until a
// structural mutation (Insert/Move/merge) invalidates it — repeated reads
// of an unchanged list are O(n) map lookups instead of a rebuild + sort.
func (l *RGAListState) sortedNodes() []*RGANode {
	if len(l.Nodes) == 0 {
		return nil
	}

	if l.order != nil {
		result := make([]*RGANode, 0, len(l.order))
		for _, key := range l.order {
			if node := l.Nodes[key]; node != nil {
				result = append(result, node)
			}
		}
		return result
	}

	// Group the nodes by parent, each with the key it is stored under.
	type entry struct {
		key  string
		node *RGANode
	}
	children := make(map[string][]entry)
	for key, node := range l.Nodes {
		if node == nil {
			continue // from Go code or another codec than JSON
		}
		parentKey := rgaNodeKey(node.ParentID)
		children[parentKey] = append(children[parentKey], entry{key, node})
	}

	// Sort siblings: higher HLC first (newer concurrent inserts appear
	// first). Only a malformed state has two nodes with one id, and those go
	// by key.
	for _, c := range children {
		sort.Slice(c, func(i, j int) bool {
			if order := c[i].node.ID.Compare(c[j].node.ID); order != 0 {
				return order > 0
			}
			return c[i].key < c[j].key
		})
	}

	// Depth-first from the head, on an explicit stack: running out of
	// goroutine stack kills the process. Each group of siblings is taken out
	// as it is entered, so a stored node that is its own ancestor cannot send
	// the walk round again.
	result := make([]*RGANode, 0, len(l.Nodes))
	order := make([]string, 0, len(l.Nodes))
	var stack []entry
	enter := func(parent HLC) {
		parentKey := rgaNodeKey(parent)
		siblings := children[parentKey]
		delete(children, parentKey)
		for i := len(siblings) - 1; i >= 0; i-- {
			stack = append(stack, siblings[i])
		}
	}
	enter(HLC{})
	for len(stack) > 0 {
		next := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		result = append(result, next.node)
		order = append(order, next.key)
		enter(next.node.ID)
	}
	l.order = order

	return result
}

// rgaPlaceholder is the node a delete leaves when its insert has not arrived
// yet. It knows the element's id and nothing else, so it sits at the head
// with no value until the insert brings the real position.
func rgaPlaceholder(id HLC) *RGANode {
	return &RGANode{ID: id, NodeID: id.NodeID, Tombstone: true}
}

// isPlaceholder reports whether n holds no more than rgaPlaceholder knows. A
// nil value reads back from storage as null.
func (n *RGANode) isPlaceholder() bool {
	return n.Tombstone && n.ParentID.IsZero() &&
		(len(n.Value) == 0 || string(n.Value) == "null")
}

// MergeList merges two RGA list states. The result contains all nodes from
// both lists with tombstones preserved. A node that only a delete has named
// so far takes its position and value from the side that has the insert. This
// is commutative, associative, and idempotent.
func MergeList(local, remote *RGAListState) *RGAListState {
	if local == nil {
		return remote
	}
	if remote == nil {
		return local
	}

	merged := NewRGAListState()

	// Copy all local nodes.
	for key, node := range local.Nodes {
		if node == nil {
			continue
		}
		cp := *node
		merged.Nodes[key] = &cp
	}

	// Merge remote nodes.
	for key, remoteNode := range remote.Nodes {
		if remoteNode != nil {
			merged.mergeNode(key, remoteNode)
		}
	}

	return merged
}

// mergeNode merges a copy of node into the one under key.
func (l *RGAListState) mergeNode(key string, node *RGANode) {
	known := l.Nodes[key]
	if known == nil {
		cp := *node
		l.Nodes[key] = &cp
		return
	}
	// Both are the same node. Tombstone wins (if either is tombstoned).
	tombstone := known.Tombstone || node.Tombstone
	if known.isPlaceholder() && !node.isPlaceholder() {
		*known = *node
	}
	known.Tombstone = tombstone
	if known.isPlaceholder() {
		// Older versions named the deleting node here. Settle on one name, or
		// two peers would keep swapping theirs.
		known.NodeID = known.ID.NodeID
	}
}

// ListOp represents a list operation for the sync transport.
type ListOp struct {
	Op       ListOpType      `json:"op"`
	NodeID   HLC             `json:"node_id,omitempty"`
	ParentID HLC             `json:"parent_id,omitempty"`
	Value    json.RawMessage `json:"value,omitempty"`
}

// ListOpType identifies the list operation.
type ListOpType string

const (
	ListOpInsert ListOpType = "insert"
	ListOpDelete ListOpType = "delete"
	ListOpMove   ListOpType = "move"
)

// ToFieldState converts to the generic FieldState representation.
func (l *RGAListState) ToFieldState(clock HLC, nodeID string) *FieldState {
	elements := l.Elements()
	raw, err := json.Marshal(elements)
	if err != nil {
		return nil
	}
	return &FieldState{
		Type:      TypeList,
		HLC:       clock,
		NodeID:    nodeID,
		Value:     raw,
		ListState: l,
	}
}

// ListFromFieldState reconstructs an RGAListState from a FieldState.
func ListFromFieldState(fs *FieldState) *RGAListState {
	if fs == nil || fs.Type != TypeList {
		return nil
	}
	if fs.ListState == nil {
		return NewRGAListState()
	}
	return fs.ListState
}

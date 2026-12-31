package crdt

import (
	"encoding/json"
	"sort"
	"strings"
)

// DocumentCRDTState holds nested document CRDT state. Each path
// (e.g., "address.city", "tags", "meta.count") is independently mergeable
// with its own CRDT type, enabling JSON-like nested structures where
// different subtrees can use different conflict resolution strategies.
type DocumentCRDTState struct {
	// Fields maps dot-separated paths to their field-level CRDT state.
	// Paths use "." as the separator for nesting.
	// Example: "address.city" → LWW, "tags" → Set, "views" → Counter.
	Fields map[string]*FieldState `json:"fields"`

	// ResetHLC marks a whole-document replacement. Older path states are
	// discarded during merge so removed fields cannot return on replay.
	ResetHLC *HLC `json:"reset_hlc,omitempty"`

	// Deleted maps a deleted path to the clock of its latest delete. The
	// delete covers the path and everything under it: a state there older
	// than the delete is discarded during merge, so it cannot return when it
	// arrives late. States written by older versions
	// have none.
	Deleted map[string]HLC `json:"deleted,omitempty"`
}

// maxDocumentDepth is how many documents can be nested in one another. A
// client edits paths, and never makes even one nested document, but a peer can
// send thousands, and clients run out of stack on those.
const maxDocumentDepth = 32

// UnmarshalJSON implements json.Unmarshaler. Every state from a peer or from
// the shadow table comes through here, so this is where a field that older
// clients fail on is left behind: a null, one of an unknown type, one whose
// path has more than maxPathParts parts, and a document nested more than
// maxDocumentDepth deep. A missing fields map reads as an empty one.
func (d *DocumentCRDTState) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return nil
	}
	var raw rawDocument
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*d = *raw.state(1)
	return nil
}

// rawDocument and rawField decode a document and all that is nested in it in
// one go. With an UnmarshalJSON call for each level, every level would read
// all the levels below it again.
type rawDocument struct {
	documentWithoutMethods
	Fields map[string]*rawField `json:"fields"`
}

type rawField struct {
	fieldWithoutMethods
	DocState *rawDocument `json:"doc_state"`
}

type documentWithoutMethods DocumentCRDTState

func (r *rawDocument) state(depth int) *DocumentCRDTState {
	d := DocumentCRDTState(r.documentWithoutMethods)
	d.Fields = make(map[string]*FieldState, len(r.Fields))
	for path, raw := range r.Fields {
		if raw == nil || raw.Type != "" && !ValidCRDTType(string(raw.Type)) || pathTooLong(path) {
			continue
		}
		fs := (*FieldState)(&raw.fieldWithoutMethods)
		fs.dropDeepValue()
		if raw.DocState != nil {
			if depth == maxDocumentDepth {
				continue
			}
			fs.DocState = raw.DocState.state(depth + 1)
		}
		d.Fields[path] = fs
	}
	return &d
}

// NewDocumentCRDTState creates an empty document CRDT state.
func NewDocumentCRDTState() *DocumentCRDTState {
	return &DocumentCRDTState{
		Fields: make(map[string]*FieldState),
	}
}

// SetField sets a field at the given path with LWW semantics.
func (d *DocumentCRDTState) SetField(path string, value any, clock HLC, nodeID string) error {
	if pathTooLong(path) {
		return errPathTooLong
	}
	raw, err := marshalValue(value)
	if err != nil {
		return err
	}
	d.SetFieldState(path, &FieldState{
		Type:   TypeLWW,
		HLC:    clock,
		NodeID: nodeID,
		Value:  raw,
	})
	return nil
}

// SetFieldState sets a field at the given path with an explicit FieldState.
// Use this for non-LWW types (counters, sets, lists). A path can have 100
// parts: reading the state again leaves out a field with more.
func (d *DocumentCRDTState) SetFieldState(path string, fs *FieldState) {
	if d.Fields == nil {
		d.Fields = make(map[string]*FieldState)
	}
	d.Fields[path] = fs
}

// GetField returns the resolved value at the given path.
// Returns nil if the path doesn't exist.
func (d *DocumentCRDTState) GetField(path string) *FieldState {
	return d.Fields[path]
}

// DeleteField removes a field at the given path and all its children. It
// leaves no trace, so merging a state that still holds the field brings it
// back. Use DeleteFieldAt for a delete that other replicas must keep.
func (d *DocumentCRDTState) DeleteField(path string) {
	prefix := path + "."
	for key := range d.Fields {
		if key == path || strings.HasPrefix(key, prefix) {
			delete(d.Fields, key)
		}
	}
}

// DeleteFieldAt deletes the field at the given path and all its children, as
// of clock, and records the delete so that it wins over older states of those
// fields in every later merge. Fields newer than clock stay.
func (d *DocumentCRDTState) DeleteFieldAt(path string, clock HLC) {
	d.Deleted = mergeDeletes(d.ResetHLC, d.Deleted, map[string]HLC{path: clock})
	for key, fs := range d.Fields {
		if d.discards(key, fs) {
			delete(d.Fields, key)
		}
	}
}

// discards reports whether a state at path is missing, or older than a
// whole-document replacement or a delete that covers it.
func (d *DocumentCRDTState) discards(path string, fs *FieldState) bool {
	if fs == nil {
		return true
	}
	if d.ResetHLC != nil && d.ResetHLC.After(fs.HLC) {
		return true
	}
	if at, ok := d.Deleted[path]; ok && at.After(fs.HLC) {
		return true
	}
	return deletedAbove(d.Deleted, path, fs.HLC)
}

// deletedAbove reports whether a delete of one of path's ancestors is newer
// than clock.
func deletedAbove(deleted map[string]HLC, path string, clock HLC) bool {
	if len(deleted) == 0 {
		return false
	}
	for i := strings.LastIndexByte(path, '.'); i >= 0; i = strings.LastIndexByte(path[:i], '.') {
		if at, ok := deleted[path[:i]]; ok && at.After(clock) {
			return true
		}
	}
	return false
}

// mergeDeletes keeps the latest delete of each path and drops the ones that
// no longer say anything: those a whole-document replacement or a newer
// delete of an ancestor already covers. Returns nil when none are left.
func mergeDeletes(reset *HLC, a, b map[string]HLC) map[string]HLC {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	latest := make(map[string]HLC, len(a)+len(b))
	for _, side := range []map[string]HLC{a, b} {
		for path, at := range side {
			if have, ok := latest[path]; !ok || at.After(have) {
				latest[path] = at
			}
		}
	}
	var kept map[string]HLC
	for path, at := range latest {
		if (reset != nil && !at.After(*reset)) || deletedAbove(latest, path, at) {
			continue
		}
		if kept == nil {
			kept = make(map[string]HLC, len(latest))
		}
		kept[path] = at
	}
	return kept
}

// Paths returns all field paths sorted alphabetically.
func (d *DocumentCRDTState) Paths() []string {
	paths := make([]string, 0, len(d.Fields))
	for p := range d.Fields {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	return paths
}

// Resolve converts the document state to a nested map structure.
// This is the "materialized view" of the document.
//
// When a path holds a value and so does a path under it, the nested one wins,
// whichever is newer: a = 5 and a.b = 1 resolve to {"a": {"b": 1}}. If the
// value at the parent is an object, the nested paths are set inside it.
func (d *DocumentCRDTState) Resolve() map[string]any {
	result := make(map[string]any)

	// In sorted order a parent comes before the paths under it.
	for _, path := range d.Paths() {
		parts := strings.Split(path, ".")
		setNestedValue(result, parts, resolveFieldValue(d.Fields[path]))
	}

	return result
}

func setNestedValue(m map[string]any, parts []string, value any) {
	for i := 0; i < len(parts)-1; i++ {
		sub, ok := m[parts[i]]
		if !ok {
			sub = make(map[string]any)
			m[parts[i]] = sub
		}
		if subMap, ok := sub.(map[string]any); ok {
			m = subMap
		} else {
			// Conflict: a leaf value exists at a non-leaf path.
			// The nested path wins.
			newMap := make(map[string]any)
			m[parts[i]] = newMap
			m = newMap
		}
	}
	m[parts[len(parts)-1]] = value
}

func resolveFieldValue(fs *FieldState) any {
	if fs == nil {
		return nil
	}
	switch fs.Type {
	case TypeLWW:
		var v any
		if fs.Value != nil {
			json.Unmarshal(fs.Value, &v) //nolint:errcheck // best-effort display value
		}
		return v
	case TypeCounter:
		if fs.CounterState != nil {
			return fs.CounterState.Value()
		}
		return int64(0)
	case TypeSet:
		if fs.SetState != nil {
			return fs.SetState.Elements()
		}
		return []json.RawMessage{}
	case TypeList:
		if fs.ListState != nil {
			return fs.ListState.Elements()
		}
		return []json.RawMessage{}
	default:
		if fs.Value == nil && fs.DocState != nil {
			return fs.DocState.Resolve() // Its copy was nested too deep.
		}
		var v any
		if fs.Value != nil {
			json.Unmarshal(fs.Value, &v) //nolint:errcheck // best-effort display value
		}
		return v
	}
}

// MergeDocument merges two document CRDT states by merging each path
// independently using the MergeEngine. States older than a whole-document
// replacement or a path delete on either side are discarded.
//
// This is commutative and idempotent. It is associative while every path
// holds LWW values, which is all a {path, value} change can write. Two cases
// can depend on how three or more states are grouped: a path that holds
// different types, where the higher clock wins and the other side is lost,
// and a counter, set or list at a path that is also deleted or replaced,
// because only its latest clock is compared with the delete.
func MergeDocument(local, remote *DocumentCRDTState) (*DocumentCRDTState, error) {
	if local == nil {
		return remote, nil
	}
	if remote == nil {
		return local, nil
	}

	merged := NewDocumentCRDTState()
	merged.ResetHLC = local.ResetHLC
	if remote.ResetHLC != nil && (merged.ResetHLC == nil || remote.ResetHLC.After(*merged.ResetHLC)) {
		merged.ResetHLC = remote.ResetHLC
	}
	merged.Deleted = mergeDeletes(merged.ResetHLC, local.Deleted, remote.Deleted)
	engine := NewMergeEngine()

	// Collect all paths.
	allPaths := make(map[string]bool)
	for p := range local.Fields {
		allPaths[p] = true
	}
	for p := range remote.Fields {
		allPaths[p] = true
	}

	for path := range allPaths {
		localFS := local.Fields[path]
		remoteFS := remote.Fields[path]
		if merged.discards(path, localFS) {
			localFS = nil
		}
		if merged.discards(path, remoteFS) {
			remoteFS = nil
		}
		if localFS == nil && remoteFS == nil {
			continue
		}

		result, err := engine.MergeField(localFS, remoteFS)
		if err != nil {
			// Type mismatch at the same path: higher HLC wins. A path only
			// one side has merges without error, so both are here.
			result = localFS
			if remoteFS.HLC.After(localFS.HLC) {
				result = remoteFS
			}
		}
		merged.Fields[path] = result
	}

	return merged, nil
}

// ToFieldState converts to the generic FieldState representation.
func (d *DocumentCRDTState) ToFieldState(clock HLC, nodeID string) *FieldState {
	resolved := d.Resolve()
	raw, err := json.Marshal(resolved)
	if err != nil {
		return nil
	}
	return &FieldState{
		Type:     TypeDocument,
		HLC:      clock,
		NodeID:   nodeID,
		Value:    raw,
		DocState: d,
	}
}

// DocumentFromFieldState reconstructs a DocumentCRDTState from a FieldState.
func DocumentFromFieldState(fs *FieldState) *DocumentCRDTState {
	if fs == nil || fs.Type != TypeDocument {
		return nil
	}
	if fs.DocState == nil {
		return NewDocumentCRDTState()
	}
	return fs.DocState
}

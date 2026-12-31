package crdt

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A field can be stored with two types: a peer gave it one, and this server's
// model gives it another. The newest type is the field's value. Nothing about
// it may fail, because a record is read as a whole.

func setState(t *testing.T, ts int64, node string, elements ...string) *FieldState {
	t.Helper()
	set := NewORSetState()
	for _, elem := range elements {
		require.NoError(t, set.Add(elem, node, applyHLC(ts, node)))
	}
	return set.ToFieldState(applyHLC(ts, node), node)
}

func lwwState(ts int64, node string) *FieldState {
	return &FieldState{Type: TypeLWW, HLC: applyHLC(ts, node), NodeID: node, Value: json.RawMessage(`"odd"`)}
}

func store(t *testing.T, plugin *Plugin, states ...*FieldState) {
	t.Helper()
	for _, fs := range states {
		require.NoError(t, plugin.metadata.WriteFieldStateAt(t.Context(), "t", "1", "f", fs, fs.HLC))
	}
}

func storedElements(t *testing.T, plugin *Plugin) string {
	t.Helper()
	state, err := plugin.metadata.ReadState(t.Context(), "t", "1")
	require.NoError(t, err)
	require.Equal(t, TypeSet, state.Fields["f"].Type)
	return elementsJSON(t, state.Fields["f"].SetState.Elements())
}

// Rows come back in any order, and all of them have to give one value.
func TestMistypedField_ReadsTheSameInAnyOrder(t *testing.T) {
	for _, order := range [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
		rows := []*FieldState{setState(t, 1, "a", "x"), lwwState(2, "b"), setState(t, 3, "c", "y")}
		plugin := cyclePlugin()
		for _, i := range order {
			store(t, plugin, rows[i])
		}
		assert.JSONEq(t, `["x","y"]`, storedElements(t, plugin), "%v", order)

		// Before the last write, the other type was the newest.
		past, err := plugin.metadata.ReadStateAt(t.Context(), "t", "1", applyHLC(2, "z"))
		require.NoError(t, err)
		assert.Equal(t, TypeLWW, past.Fields["f"].Type, "%v", order)
	}
}

func TestMistypedField_EqualClocksStillGiveOneValue(t *testing.T) {
	lww, set := lwwState(1, "a"), setState(t, 1, "a", "x")
	for _, states := range [][]*FieldState{{lww, set}, {set, lww}} {
		assert.Equal(t, TypeSet, typedFields{"f": states}.value("f").Type)
	}
}

func TestTypedFields_ReportWhatCannotBeEncoded(t *testing.T) {
	bad := &ORSetState{Entries: map[string][]Tag{"not json": {{NodeID: "a", HLC: applyHLC(1, "a")}}}}
	fs := &FieldState{Type: TypeSet, HLC: applyHLC(1, "a"), NodeID: "a", SetState: bad}
	typed := typedFields{}
	require.NoError(t, typed.add("f", fs))
	require.ErrorContains(t, typed.add("f", fs), "cannot be encoded as JSON")
	assert.Same(t, fs, typed.value("f"), "the state that was there stays")
}

// The server's own write goes on from its own set, so it knows what to remove.
func TestMistypedField_OwnWriteKeepsItsHistory(t *testing.T) {
	plugin := cyclePlugin()
	store(t, plugin, setState(t, 1, "a", "x", "y"), lwwState(2, "b"))
	require.NoError(t, plugin.writeFieldStates(t.Context(), "t", "1",
		map[string]CRDTType{"f": TypeSet}, map[string]any{"f": []string{"y", "z"}}, applyHLC(3, "server")))
	assert.JSONEq(t, `["y","z"]`, storedElements(t, plugin), "x was removed")
}

// A peer that has the field with another type cannot hold up the changes
// after it, and the newest type wins here too.
func TestMistypedField_DoesNotStopASyncer(t *testing.T) {
	carry := func(fs *FieldState) ChangeRecord {
		return ChangeRecord{Table: "t", PK: "1", Field: "f", CRDTType: fs.Type, HLC: fs.HLC, NodeID: fs.NodeID, Value: fs.Value, State: fs}
	}
	for name, tc := range map[string]struct {
		local  []*FieldState
		pulled *FieldState
		want   string
	}{
		"older":                     {[]*FieldState{setState(t, 3, "server", "x")}, lwwState(2, "b"), `["x"]`},
		"older, from the same node": {[]*FieldState{setState(t, 3, "b", "x")}, lwwState(2, "b"), `["x"]`},
		"newer":                     {[]*FieldState{lwwState(1, "b")}, setState(t, 3, "c", "y"), `["y"]`},
		"newer, with a set below it": {
			[]*FieldState{setState(t, 1, "c", "x"), lwwState(2, "b")}, setState(t, 3, "c", "y"), `["x","y"]`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			plugin := cyclePlugin()
			store(t, plugin, tc.local...)
			up := &cannedPeer{changes: []ChangeRecord{carry(tc.pulled), goodChange(9, "b", "g")}}
			_, err := NewSyncer(plugin, WithTransport(up), WithSyncTables("t")).Sync(t.Context())
			require.NoError(t, err)
			assert.JSONEq(t, tc.want, storedElements(t, plugin))
			state, err := plugin.metadata.ReadState(t.Context(), "t", "1")
			require.NoError(t, err)
			assert.JSONEq(t, `"ok"`, string(state.Fields["g"].Value), "the change after it arrived")
		})
	}
}

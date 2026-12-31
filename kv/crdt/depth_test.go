package kvcrdt_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/xraph/grove/crdt"
	kvcrdt "github.com/xraph/grove/kv/crdt"
	"github.com/xraph/grove/kv/kvtest"
)

// Reading a state leaves out a value that nests more than 500 levels deep and
// a document path with more than 100 parts, so writing one has to be an error.
func TestDepth_AWriteThatWouldBeLostIsAnError(t *testing.T) {
	nested := func(levels int) json.RawMessage {
		return json.RawMessage(strings.Repeat("[", levels) + strings.Repeat("]", levels))
	}
	path := func(parts int) string { return strings.TrimSuffix(strings.Repeat("p.", parts), ".") }
	lww := func(levels int) *crdt.FieldState {
		return &crdt.FieldState{Type: crdt.TypeLWW, NodeID: "n", Value: nested(levels)}
	}
	ctx := t.Context()
	m := kvcrdt.NewMap(kvtest.SetupStore(t), "m", kvcrdt.WithNodeID("n"))
	d := kvcrdt.NewDocument(kvtest.SetupStore(t), "d", kvcrdt.WithNodeID("n"))
	r := kvcrdt.NewRegister[json.RawMessage](kvtest.SetupStore(t), "r", kvcrdt.WithNodeID("n"))
	counter := crdt.NewPNCounterState()
	counter.Increment("n", 3)
	views := counter.ToFieldState(crdt.HLC{Timestamp: 1, NodeID: "n"}, "n")

	require.NoError(t, m.Set(ctx, "f", nested(500)))
	require.NoError(t, r.Set(ctx, nested(500)))
	require.NoError(t, d.Set(ctx, "set", nested(500)))
	require.NoError(t, d.SetFieldState(ctx, "state", lww(500)))
	require.NoError(t, d.SetFieldState(ctx, path(100), views))
	require.NoError(t, d.SetCounter(ctx, path(100), 2))

	list := crdt.NewRGAListState()
	require.NoError(t, list.Insert("x", crdt.HLC{}, "n", crdt.HLC{Timestamp: 1, NodeID: "n"}))
	copied := list.ToFieldState(crdt.HLC{Timestamp: 1, NodeID: "n"}, "n")
	copied.Value = nested(501)
	require.NoError(t, d.SetFieldState(ctx, "list", copied), "the value next to a list is only a copy")

	for name, err := range map[string]error{
		"map":            m.Set(ctx, "f", nested(501)),
		"register":       r.Set(ctx, nested(501)),
		"document":       d.Set(ctx, "set", nested(501)),
		"field state":    d.SetFieldState(ctx, "state", lww(501)),
		"state's path":   d.SetFieldState(ctx, path(101), views),
		"counter's path": d.SetCounter(ctx, path(101), 2),
	} {
		assert.ErrorContains(t, err, "more than", name)
	}

	var got json.RawMessage
	require.NoError(t, m.Get(ctx, "f", &got))
	assert.Equal(t, nested(500), got)
	state, err := d.State(ctx)
	require.NoError(t, err)
	require.Len(t, state.Fields, 4)
	assert.Equal(t, nested(500), state.Fields["set"].Value)
	assert.Equal(t, nested(500), state.Fields["state"].Value)
	assert.Equal(t, 1, crdt.ListFromFieldState(state.Fields["list"]).Len())
	fields, err := m.State(ctx)
	require.NoError(t, err)
	assert.Equal(t, "n", fields.Fields["f"].NodeID)
	assert.False(t, fields.Fields["f"].HLC.IsZero())
	assert.Equal(t, int64(5), crdt.CounterFromFieldState(state.Fields[path(100)]).Value())
}

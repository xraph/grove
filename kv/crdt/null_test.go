package kvcrdt_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/xraph/grove/crdt"
	"github.com/xraph/grove/kv/codec"
	kvcrdt "github.com/xraph/grove/kv/crdt"
	"github.com/xraph/grove/kv/kvtest"
)

// An older release could store a null text fragment or list node that a peer
// sent. MessagePack reads it back without going through UnmarshalJSON.
func TestMap_ReadsStoredNulls(t *testing.T) {
	a := crdt.HLC{Timestamp: 1, NodeID: "a"}
	for _, c := range []codec.Codec{codec.JSON(), codec.MsgPack()} {
		t.Run(c.Name(), func(t *testing.T) {
			ctx := context.Background()
			stored := crdt.NewState("t", "1")
			stored.Fields["text"] = &crdt.FieldState{Type: crdt.TypeText, HLC: a, NodeID: "a", TextState: &crdt.TextState{
				Frags: map[string][]*crdt.TextFragment{a.String(): {{Origin: a, Content: "abc", Length: 3}, nil}, "x": {nil}},
			}}
			stored.Fields["list"] = &crdt.FieldState{Type: crdt.TypeList, HLC: a, NodeID: "a", ListState: &crdt.RGAListState{
				Nodes: map[string]*crdt.RGANode{a.String(): {ID: a, NodeID: "a", Value: json.RawMessage(`"a"`)}, "x": nil},
			}}
			raw, err := c.Encode(stored)
			require.NoError(t, err)
			store := kvtest.SetupStore(t)
			require.NoError(t, store.SetRaw(ctx, "crdt:map:null", raw))

			state, err := kvcrdt.NewMap(store, "crdt:map:null", kvcrdt.WithCodec(c)).State(ctx)
			require.NoError(t, err)
			assert.Equal(t, "abc", state.Fields["text"].TextState.Value())
			assert.Equal(t, []json.RawMessage{json.RawMessage(`"a"`)}, state.Fields["list"].ListState.Elements())
		})
	}
}

// A list value that was stored without its nodes.
func TestList_AppendsToAStoredListWithoutNodes(t *testing.T) {
	for _, c := range []codec.Codec{codec.JSON(), codec.MsgPack()} {
		t.Run(c.Name(), func(t *testing.T) {
			ctx := context.Background()
			raw, err := c.Encode(map[string]any{})
			require.NoError(t, err)
			store := kvtest.SetupStore(t)
			require.NoError(t, store.SetRaw(ctx, "crdt:list:bare", raw))

			list := kvcrdt.NewList[string](store, "crdt:list:bare", kvcrdt.WithCodec(c))
			require.NoError(t, list.Append(ctx, "first"))
			got, err := list.Elements(ctx)
			require.NoError(t, err)
			assert.Equal(t, []string{"first"}, got)
		})
	}
}

package crdt

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Servers up to v1.10.6 stored a full state of a type nobody knows. No later
// change to that field could be merged, and a pull that held one stopped every
// Dart client. These tests cover the push, and rows that are already stored.

func unknownTypeChange(typ CRDTType) ChangeRecord {
	c := orderChange(typ, 5, "a")
	c.Value = json.RawMessage(`1`)
	c.State = &FieldState{Type: typ, HLC: c.HLC, NodeID: "a", Value: c.Value}
	return c
}

func goodChange(ts int64, node, field string) ChangeRecord {
	c := orderChange(TypeLWW, ts, node)
	c.Field, c.Value = field, json.RawMessage(`"ok"`)
	return c
}

// storeUnknownType writes the row such a server left behind.
func storeUnknownType(t *testing.T, store *MetadataStore, node string, typ CRDTType) {
	t.Helper()
	fs := unknownTypeChange(typ).State
	fs.NodeID = node
	require.NoError(t, store.WriteFieldStateAt(t.Context(), "t", "1", "f", fs, applyHLC(5, node)))
}

func TestUnknownType_IsRefused(t *testing.T) {
	ctx := t.Context()
	for _, typ := range []CRDTType{"foo", ""} {
		withState := unknownTypeChange(typ)
		withoutState := withState
		withoutState.State = nil
		want := "crdt: apply unknown type: " + string(typ)
		for _, bad := range []ChangeRecord{withState, withoutState} {
			_, err := ApplyChange(nil, nil, &bad)
			require.EqualError(t, err, want)

			ctrl, store := cycleServer()
			_, err = ctrl.HandlePush(ctx, &PushRequest{NodeID: "a", Changes: []ChangeRecord{goodChange(1, "a", "g"), bad}})
			require.EqualError(t, err, "crdt: change[1]: "+want)
			require.ErrorIs(t, err, ErrPushRejected)
			state, err := store.ReadState(ctx, "t", "1")
			require.NoError(t, err)
			assert.Empty(t, state.Fields, "a refused push must merge nothing")
		}
	}
}

// A record delete names no type, and one that names an odd type is still one.
func TestUnknownType_DoesNotMatterToADelete(t *testing.T) {
	for _, typ := range []CRDTType{"foo", ""} {
		ctrl, store := cycleServer()
		del := orderChange(typ, 5, "a")
		del.Tombstone = true
		_, err := ctrl.HandlePush(t.Context(), &PushRequest{NodeID: "a", Changes: []ChangeRecord{del}})
		require.NoError(t, err)
		state, err := store.ReadState(t.Context(), "t", "1")
		require.NoError(t, err)
		assert.True(t, state.Tombstone)

		resp, err := ctrl.HandlePull(t.Context(), &PullRequest{Tables: []string{"t"}, NodeID: "b"})
		require.NoError(t, err)
		require.Len(t, resp.Changes, 1)
		assert.True(t, resp.Changes[0].Tombstone)
	}
}

func TestUnknownType_AStoredOneDoesNotBlockTheField(t *testing.T) {
	ctx := t.Context()
	for _, typ := range []CRDTType{"foo", ""} {
		ctrl, store := cycleServer()
		storeUnknownType(t, store, "a", typ)

		state, err := store.ReadState(ctx, "t", "1")
		require.NoError(t, err)
		assert.Empty(t, state.Fields)
		state, err = store.ReadStateAt(ctx, "t", "1", applyHLC(9, "z"))
		require.NoError(t, err)
		assert.Empty(t, state.Fields)

		resp, err := ctrl.HandlePull(ctx, &PullRequest{Tables: []string{"t"}, NodeID: "b"})
		require.NoError(t, err)
		assert.Empty(t, resp.Changes, "a Dart client fails on one")
		assert.Equal(t, int64(5), resp.LatestHLC.Timestamp, "the next pull starts after it")

		// Both another device and the server's own app can use the field again.
		_, err = ctrl.HandlePush(ctx, &PushRequest{NodeID: "b", Changes: []ChangeRecord{goodChange(6, "b", "f")}})
		require.NoError(t, err)
		require.NoError(t, ctrl.plugin.writeFieldStates(ctx, "t", "1",
			map[string]CRDTType{"f": TypeLWW}, map[string]any{"f": "own"}, applyHLC(7, "server")))
		state, err = store.ReadState(ctx, "t", "1")
		require.NoError(t, err)
		assert.JSONEq(t, `"own"`, string(state.Fields["f"].Value))
		resp, err = ctrl.HandlePull(ctx, &PullRequest{Tables: []string{"t"}, NodeID: "b"})
		require.NoError(t, err)
		assert.Len(t, resp.Changes, 2, "the good rows of the same field are sent")
	}
}

// A window with nothing but such a row still moves the stream on.
func TestUnknownType_AStoredOneDoesNotHoldUpAStream(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	plugin := cyclePlugin()
	db := &windowReads{memShadow: newMemShadow(), since: make(chan int64, 1000)}
	plugin.metadata = NewMetadataStore(db)
	storeUnknownType(t, plugin.metadata, "a", "foo")

	ch, err := NewSyncController(plugin, WithStreamPollInterval(time.Millisecond)).StreamChangesSince(ctx, []string{"t"}, HLC{})
	require.NoError(t, err)
	deadline := time.After(5 * time.Second)
	for {
		select {
		case since := <-db.since:
			if since == 5 {
				return
			}
			require.Zero(t, since)
		case changes := <-ch:
			t.Fatalf("sent %v", changes)
		case <-deadline:
			t.Fatal("the stream reads the same row forever")
		}
	}
}

// windowReads reports where each read of a page of changes starts.
type windowReads struct {
	*memShadow
	since chan int64
}

func (w *windowReads) QueryContext(ctx context.Context, query string, args ...any) (Rows, error) {
	if len(args) == 3 {
		select {
		case w.since <- args[0].(int64):
		default:
		}
	}
	return w.memShadow.QueryContext(ctx, query, args...)
}

// upstreamWithUnknownType answers like an older server that stored one.
type upstreamWithUnknownType struct{ pushed []ChangeRecord }

func (*upstreamWithUnknownType) Pull(context.Context, *PullRequest) (*PullResponse, error) {
	return &PullResponse{
		Changes:   []ChangeRecord{unknownTypeChange("foo"), unknownTypeChange(""), goodChange(6, "b", "g")},
		LatestHLC: applyHLC(6, "b"),
	}, nil
}

func (u *upstreamWithUnknownType) Push(_ context.Context, req *PushRequest) (*PushResponse, error) {
	u.pushed = append(u.pushed, req.Changes...)
	return &PushResponse{Merged: len(req.Changes)}, nil
}

func TestUnknownType_DoesNotStopASyncer(t *testing.T) {
	ctx := t.Context()
	plugin := cyclePlugin()
	// This server stored one of its own, and has a good change after it.
	storeUnknownType(t, plugin.metadata, "server", "foo")
	require.NoError(t, plugin.writeFieldStates(ctx, "t", "1",
		map[string]CRDTType{"h": TypeLWW}, map[string]any{"h": "own"}, applyHLC(7, "server")))

	up := &upstreamWithUnknownType{}
	_, err := NewSyncer(plugin, WithTransport(up), WithSyncTables("t")).Sync(ctx)
	require.NoError(t, err)

	state, err := plugin.metadata.ReadState(ctx, "t", "1")
	require.NoError(t, err)
	assert.Len(t, state.Fields, 2)
	assert.JSONEq(t, `"ok"`, string(state.Fields["g"].Value), "the change after it arrived")
	require.Len(t, up.pushed, 1, "a newer server refuses a push that holds one")
	assert.Equal(t, "h", up.pushed[0].Field)
}

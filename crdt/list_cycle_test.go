package crdt

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A list node that is its own ancestor used to send the list walk round
// forever, and the stack overflow that ends in cannot be recovered from. These
// tests cover both ways in: changes that would create such a node, and stored
// states that already hold one.

func badListOps() map[string]ChangeRecord {
	value := json.RawMessage(`"x"`)
	zeroClock := func(op ListOp) ChangeRecord {
		c := orderList(1, "a", op)
		c.HLC = HLC{}
		return c
	}
	id := applyHLC(5, "a")
	return map[string]ChangeRecord{
		"crdt: list change missing list_op":      orderChange(TypeList, 5, "a"),
		`crdt: unknown list op "swap"`:           orderList(5, "a", ListOp{Op: "swap"}),
		"crdt: list delete missing node_id":      orderList(5, "a", ListOp{Op: ListOpDelete}),
		"crdt: list move missing node_id":        orderList(5, "a", ListOp{Op: ListOpMove, Value: value}),
		"crdt: list insert missing hlc":          zeroClock(ListOp{Op: ListOpInsert, Value: value}),
		"crdt: list move missing hlc":            zeroClock(ListOp{Op: ListOpMove, NodeID: applyHLC(1, "a"), Value: value}),
		"crdt: list insert cannot follow itself": orderList(5, "a", ListOp{Op: ListOpInsert, ParentID: id, Value: value}),
		"crdt: list move cannot follow itself":   orderList(5, "a", ListOp{Op: ListOpMove, NodeID: applyHLC(1, "a"), ParentID: id, Value: value}),
		"crdt: list move cannot replace itself":  orderList(5, "a", ListOp{Op: ListOpMove, NodeID: id, Value: value}),
	}
}

func TestApplyChange_RefusesListOpsWithoutTheirOwnID(t *testing.T) {
	good := orderList(1, "a", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"kept"`)})
	for want, bad := range badListOps() {
		t.Run(want, func(t *testing.T) {
			_, err := ApplyChange(nil, nil, &bad)
			require.EqualError(t, err, want)

			fs := foldOrder(t, []ChangeRecord{good})
			before := mustJSON(t, fs)
			_, err = ApplyChange(nil, fs, &bad)
			require.EqualError(t, err, want)
			assert.Equal(t, before, mustJSON(t, fs), "a refused change must not touch the field")
		})
	}
}

func cyclePlugin(opts ...Option) *Plugin {
	plugin := New(append(opts, WithNodeID("server"))...)
	plugin.metadata = NewMetadataStore(newMemShadow())
	return plugin
}

func cycleServer() (*SyncController, *MetadataStore) {
	plugin := cyclePlugin()
	return NewSyncController(plugin), plugin.metadata
}

// The reported crash: push the change, then read the record.
func TestHandlePush_RefusesMalformedListOps(t *testing.T) {
	ctx := context.Background()
	for want, bad := range badListOps() {
		t.Run(want, func(t *testing.T) {
			ctrl, store := cycleServer()
			good := orderList(1, "a", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"kept"`)})
			_, err := ctrl.HandlePush(ctx, &PushRequest{NodeID: "a", Changes: []ChangeRecord{good, bad}})
			require.EqualError(t, err, "crdt: change[1]: "+want)
			require.ErrorIs(t, err, ErrPushRejected)
			assert.Equal(t, http.StatusUnprocessableEntity, PushErrorStatus(err))

			state, err := store.ReadState(ctx, "t", "1")
			require.NoError(t, err)
			assert.Empty(t, state.Fields, "a refused push must merge nothing")

			// The server still works, and takes the good change on its own.
			_, err = ctrl.HandlePush(ctx, &PushRequest{NodeID: "a", Changes: []ChangeRecord{good}})
			require.NoError(t, err)
			state, err = store.ReadState(ctx, "t", "1")
			require.NoError(t, err)
			assert.Equal(t, []string{`"kept"`}, listValues(state.Fields["f"]))
		})
	}
}

func TestHTTPPush_AnswersAMalformedListOpWith422(t *testing.T) {
	srv := httptest.NewServer(NewHTTPHandler(cyclePlugin()))
	defer srv.Close()

	body := `{"node_id":"a","changes":[{"table":"t","pk":"1","field":"f","crdt_type":"list",` +
		`"hlc":{"ts":"5","c":0,"node":"a"},"node_id":"a","list_op":{"op":"delete"}}]}`
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/push", strings.NewReader(body))
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusUnprocessableEntity, resp.StatusCode)
}

// Deleting the whole record never looks at the list op.
func TestHandlePush_RecordDeleteOfAListIgnoresTheOp(t *testing.T) {
	ctx := context.Background()
	ctrl, store := cycleServer()
	del := orderChange(TypeList, 5, "a")
	del.Tombstone = true
	resp, err := ctrl.HandlePush(ctx, &PushRequest{NodeID: "a", Changes: []ChangeRecord{del}})
	require.NoError(t, err)
	assert.Equal(t, 1, resp.Merged)
	state, err := store.ReadState(ctx, "t", "1")
	require.NoError(t, err)
	assert.True(t, state.Tombstone)
}

// cycleGolden is testdata/list_cycle_golden.json, which crdt-js and crdt-dart
// read to prove that they show the same list and refuse the same changes.
type cycleGolden struct {
	States  []cycleState  `json:"states"`
	Refused []cycleChange `json:"refused"`
}

type cycleState struct {
	Name  string            `json:"name"`
	State *RGAListState     `json:"state"`
	Value []json.RawMessage `json:"value"`
	IDs   []HLC             `json:"ids"`
}

type cycleChange struct {
	Change ChangeRecord `json:"change"`
	Error  string       `json:"error"`
}

func cycleStates() []cycleState {
	at := func(ts int64) HLC { return HLC{Timestamp: ts, NodeID: "a"} }
	node := func(id, parent HLC, value string) *RGANode {
		return &RGANode{ID: id, NodeID: "a", ParentID: parent, Value: json.RawMessage(fmt.Sprintf("%q", value))}
	}
	dead := func(n *RGANode) *RGANode { n.Tombstone = true; return n }
	list := func(nodes ...*RGANode) *RGAListState {
		l := NewRGAListState()
		for _, n := range nodes {
			l.Nodes[rgaNodeKey(n.ID)] = n
		}
		return l
	}
	zero := HLC{}
	states := []cycleState{
		{Name: "delete without a node_id", State: list(
			node(at(1), zero, "a"), node(at(2), at(1), "b"), rgaPlaceholder(zero))},
		{Name: "only a delete without a node_id", State: list(rgaPlaceholder(zero))},
		{Name: "insert at the zero clock", State: list(
			node(at(1), zero, "a"), node(zero, zero, "zero"), node(at(-1), zero, "before zero"))},
		{Name: "zero node below a real one", State: list(
			node(at(5), zero, "e"), node(at(3), zero, "c"), node(at(4), at(5), "d"),
			node(zero, at(5), "zero"), node(at(-2), at(5), "last"))},
		{Name: "node that follows itself", State: list(
			node(at(1), zero, "a"), node(at(2), at(2), "lost"), node(at(3), at(2), "below lost"))},
		{Name: "deleted node that follows itself", State: list(
			node(at(1), zero, "a"), dead(node(at(2), at(2), "lost")))},
		{Name: "two nodes that follow each other", State: list(
			node(at(1), zero, "a"), node(at(2), at(3), "x"), node(at(3), at(2), "y"), node(at(4), at(1), "b"))},
		{Name: "two nodes with one id, one below the other", State: &RGAListState{Nodes: map[string]*RGANode{
			"k1": node(at(1), zero, "x"), "k2": node(at(1), at(1), "y"), "k3": node(at(2), at(1), "z"),
		}}},
		{Name: "nodes with one id side by side", State: &RGAListState{Nodes: map[string]*RGANode{
			"b": node(at(1), zero, "b"), "a": node(at(1), zero, "a"), "c": node(at(1), zero, "c"),
			"\U0001F600": node(at(1), zero, "astral"), "\uFFFD": node(at(1), zero, "replacement"),
		}}},
		{Name: "zero node with children", State: list(
			node(at(1), zero, "a"), node(zero, at(9), "zero"), node(at(2), zero, "b"))},
		{Name: "null node", State: &RGAListState{Nodes: map[string]*RGANode{
			"gone": nil, rgaNodeKey(at(1)): node(at(1), zero, "a"),
		}}},
		{Name: "only a null node", State: &RGAListState{Nodes: map[string]*RGANode{"gone": nil}}},
		{Name: "no nodes map", State: &RGAListState{}},
		{Name: "keys that JavaScript objects inherit", State: &RGAListState{Nodes: map[string]*RGANode{
			"constructor": node(at(3), zero, "c"), "__proto__": node(at(2), zero, "p"), "toString": node(at(1), at(2), "s"),
		}}},
	}

	// Random links, where any node can follow any other, itself or the head.
	r := rand.New(rand.NewSource(7))
	for i := 0; i < 40; i++ {
		l := NewRGAListState()
		n := 2 + r.Intn(8)
		for k := 0; k < n; k++ {
			pick := func() HLC {
				if ts := int64(r.Intn(6)); ts > 0 {
					return at(ts)
				}
				return HLC{}
			}
			nd := node(pick(), pick(), fmt.Sprintf("v%d", k))
			nd.Tombstone = r.Intn(5) == 0
			l.Nodes[fmt.Sprintf("n%d", k)] = nd
		}
		states = append(states, cycleState{Name: fmt.Sprintf("random %d", i), State: l})
	}
	return states
}

// reloadList reads a list back the way a push, a pull or the shadow table does.
func reloadList(t *testing.T, l *RGAListState) *RGAListState {
	t.Helper()
	var out RGAListState
	require.NoError(t, json.Unmarshal([]byte(mustJSON(t, l)), &out))
	return &out
}

func TestListCycle_StoredStatesReadWithoutHanging(t *testing.T) {
	ctx := context.Background()
	for _, c := range cycleStates() {
		t.Run(c.Name, func(t *testing.T) {
			load := func() *RGAListState { return reloadList(t, c.State) }
			want := load().Elements()
			for k := 0; k < 5; k++ {
				assert.Equal(t, want, load().Elements(), "every read gives one answer")
			}
			l := load()
			assert.Equal(t, want, l.Elements())
			assert.Equal(t, want, l.Elements(), "the cached read matches the first")
			assert.Len(t, l.NodeIDs(), len(want))
			l.Compact(applyHLC(100, "z"))
			assert.LessOrEqual(t, len(l.Elements()), len(want), "compaction ends too")

			// Two devices' rows for one field, which a read merges.
			_, store := cycleServer()
			for i, device := range []string{"a", "b"} {
				fs := &FieldState{Type: TypeList, HLC: applyHLC(int64(50+i), device), NodeID: device, ListState: load()}
				require.NoError(t, store.WriteFieldState(ctx, "t", "1", "f", fs))
			}
			state, err := store.ReadState(ctx, "t", "1")
			require.NoError(t, err)
			assert.Equal(t, want, state.Fields["f"].ListState.Elements())
			assert.NotEmpty(t, InspectState(state).String())
		})
	}
}

// A database that an older server wrote a bad delete into keeps syncing: the
// state a peer pulls from it is taken, and later edits land on it.
func TestListCycle_StoredStateStillSyncs(t *testing.T) {
	ctx := context.Background()
	stored := foldOrder(t, []ChangeRecord{orderList(1, "a", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"a"`)})})
	stored.ListState.Nodes[rgaNodeKey(HLC{})] = rgaPlaceholder(HLC{})

	ctrl, store := cycleServer()
	require.NoError(t, store.WriteFieldState(ctx, "t", "1", "f", stored))
	pulled, err := ctrl.HandlePull(ctx, &PullRequest{Tables: []string{"t"}})
	require.NoError(t, err)
	require.Len(t, pulled.Changes, 1)

	peer, peerStore := cycleServer()
	_, err = peer.HandlePush(ctx, &PushRequest{NodeID: "a", Changes: pulled.Changes})
	require.NoError(t, err)
	next := orderList(9, "b", ListOp{Op: ListOpInsert, ParentID: applyHLC(1, "a"), Value: json.RawMessage(`"b"`)})
	_, err = peer.HandlePush(ctx, &PushRequest{NodeID: "b", Changes: []ChangeRecord{next}})
	require.NoError(t, err)

	state, err := peerStore.ReadState(ctx, "t", "1")
	require.NoError(t, err)
	assert.Equal(t, []string{`"a"`, `"b"`}, listValues(state.Fields["f"]))
}

// The zero id belongs to the head. An item that has it can be neither deleted
// nor followed, so it is not shown, and not passed on to older clients, which
// hang on it.
func TestListCycle_AZeroIDIsNeverShownOrSent(t *testing.T) {
	ctx := context.Background()
	for _, c := range cycleStates() {
		assert.NotContains(t, reloadList(t, c.State).NodeIDs(), HLC{}, c.Name)

		ctrl, store := cycleServer()
		require.NoError(t, store.WriteFieldState(ctx, "t", "1", "f",
			&FieldState{Type: TypeList, HLC: applyHLC(9, "a"), NodeID: "a", ListState: c.State}))
		pulled, err := ctrl.HandlePull(ctx, &PullRequest{Tables: []string{"t"}})
		require.NoError(t, err)
		require.Len(t, pulled.Changes, 1, c.Name)
		for _, node := range pulled.Changes[0].State.ListState.Nodes {
			assert.False(t, node.ID.IsZero(), c.Name)
		}
	}
}

func listStateChange(ts int64, nodes string) string {
	return fmt.Sprintf(`{"table":"t","pk":"1","field":"f","crdt_type":"list","hlc":{"ts":"%[1]d","c":0,"node":"a"},"node_id":"a",`+
		`"state":{"type":"list","hlc":{"ts":"%[1]d","c":0,"node":"a"},"node_id":"a","list_state":%[2]s}}`, ts, nodes)
}

// A null node used to panic in the merge. Over a WebSocket nothing recovers
// that, so two pushes ended the process.
func TestWebSocket_SurvivesNullListNodes(t *testing.T) {
	ctrl, store := cycleServer()
	conn := &cycleConn{}
	for i, nodes := range []string{`{"nodes":{}}`, `{"nodes":{"x":null}}`, `{"nodes":null}`, `{}`, `{"nodes":{"x":null}}`} {
		conn.in = append(conn.in, fmt.Sprintf(`{"type":%q,"request_id":"r%d","payload":{"node_id":"a","changes":[%s]}}`,
			WSPushRequest, i, listStateChange(int64(5+i), nodes)))
	}
	_ = NewWebSocketHandler(ctrl, conn, nil).Serve(context.Background())

	require.Len(t, conn.out, 5)
	for _, answer := range conn.out {
		assert.Contains(t, answer, `"merged":1`)
	}
	state, err := store.ReadState(context.Background(), "t", "1")
	require.NoError(t, err)
	assert.Equal(t, `{"nodes":{}}`, mustJSON(t, state.Fields["f"].ListState), "no peer is sent a null node")
}

type cycleConn struct{ in, out []string }

func (c *cycleConn) ReadMessage() ([]byte, error) {
	if len(c.in) == 0 {
		return nil, io.EOF
	}
	next := c.in[0]
	c.in = c.in[1:]
	return []byte(next), nil
}
func (c *cycleConn) WriteMessage(b []byte) error { c.out = append(c.out, string(b)); return nil }
func (c *cycleConn) Close() error                { return nil }

// A hub pulls whatever its upstream holds, in a goroutine that nothing
// recovers either. The upstream here is an older server that kept the null.
func TestSyncer_SurvivesNullListNodes(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"changes":[`+listStateChange(6, `{"nodes":{"x":null}}`)+`],"latest_hlc":{"ts":"6","c":0,"node":"a"}}`)
	}))
	defer upstream.Close()

	ctx := context.Background()
	plugin := cyclePlugin()
	kept := foldOrder(t, []ChangeRecord{orderList(1, "a", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"kept"`)})})
	require.NoError(t, plugin.metadata.WriteFieldState(ctx, "t", "1", "f", kept))
	_, err := NewSyncer(plugin, WithTransport(HTTPTransport(upstream.URL)), WithSyncTables("t")).Sync(ctx)
	require.NoError(t, err)

	state, err := plugin.metadata.ReadState(ctx, "t", "1")
	require.NoError(t, err)
	assert.Equal(t, []string{`"kept"`}, listValues(state.Fields["f"]))
	assert.Equal(t, int64(6), state.Fields["f"].HLC.Timestamp, "the pulled state was merged")
}

func TestRGAListState_UnmarshalRefusesAWrongShape(t *testing.T) {
	var l RGAListState
	assert.Error(t, json.Unmarshal([]byte(`{"nodes":[]}`), &l))
}

func TestRGAListState_UnmarshalReplacesWhatWasThere(t *testing.T) {
	list := func(ts int64, value string) string {
		l := NewRGAListState()
		require.NoError(t, l.Insert(value, HLC{}, "a", applyHLC(ts, "a")))
		return mustJSON(t, l)
	}
	var l RGAListState
	for ts, value := range []string{"first", "second"} {
		require.NoError(t, json.Unmarshal([]byte(list(int64(ts+1), value)), &l))
		assert.Equal(t, fmt.Sprintf("[%q]", value), mustJSON(t, l.Elements()))
	}
}

// Writing the model reads the stored list first, whatever it holds.
func TestListCycle_ModelWritesOverStoredStates(t *testing.T) {
	ctx := context.Background()
	for _, c := range cycleStates() {
		t.Run(c.Name, func(t *testing.T) {
			p := cyclePlugin()
			require.NoError(t, p.metadata.WriteFieldState(ctx, "t", "1", "f",
				&FieldState{Type: TypeList, HLC: applyHLC(1, "a"), NodeID: "a", ListState: c.State}))
			shown := reloadList(t, c.State).Elements()
			want := make([]any, 0, len(shown)+1)
			for _, raw := range shown {
				var v any
				require.NoError(t, json.Unmarshal(raw, &v))
				want = append(want, v)
			}
			want = append(want, "new")
			require.NoError(t, p.writeFieldStates(ctx, "t", "1", map[string]CRDTType{"f": TypeList}, map[string]any{"f": want}, applyHLC(100, "server")))
			state, err := p.metadata.ReadState(ctx, "t", "1")
			require.NoError(t, err)
			// In any order: "after this item" is unclear when two share an id.
			assert.ElementsMatch(t, append(shown, json.RawMessage(`"new"`)), state.Fields["f"].ListState.Elements())
		})
	}
}

// Two deletes that name different ids under one stored key: the first stays,
// as in crdt-js and crdt-dart.
func TestMergeList_TwoPlaceholdersUnderOneKey(t *testing.T) {
	one := &RGAListState{Nodes: map[string]*RGANode{"k": rgaPlaceholder(applyHLC(1, "a"))}}
	two := &RGAListState{Nodes: map[string]*RGANode{"k": rgaPlaceholder(applyHLC(2, "b"))}}
	assert.Equal(t, applyHLC(1, "a"), MergeList(one, two).Nodes["k"].ID)
	assert.Equal(t, applyHLC(2, "b"), MergeList(two, one).Nodes["k"].ID)

	// Older versions named the deleting node in a placeholder.
	one.Nodes["k"].NodeID = "deleter"
	merged := MergeList(one, two).Nodes["k"]
	assert.Equal(t, applyHLC(1, "a"), merged.ID)
	assert.Equal(t, "a", merged.NodeID)
}

func TestApplyChange_InsertUsesItsOwnNodeID(t *testing.T) {
	op := orderList(5, "a", ListOp{Op: ListOpInsert, NodeID: applyHLC(3, "b"), Value: json.RawMessage(`"x"`)})
	assert.Equal(t, []HLC{applyHLC(3, "b")}, foldOrder(t, []ChangeRecord{op}).ListState.NodeIDs())
}

// The check looks at what the hook returned, and names the change by its place
// in the push rather than among those the hook let through.
type cycleHook struct {
	BaseSyncHook
	before func(*ChangeRecord) *ChangeRecord
}

func (h cycleHook) BeforeInboundChange(_ context.Context, c *ChangeRecord) (*ChangeRecord, error) {
	return h.before(c), nil
}

func TestHandlePush_ChecksListOpsAfterTheHook(t *testing.T) {
	ctx := context.Background()
	good := orderList(1, "a", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"ok"`)})
	bad := orderList(5, "a", ListOp{Op: ListOpDelete})
	push := func(before func(*ChangeRecord) *ChangeRecord, changes ...ChangeRecord) error {
		ctrl := NewSyncController(cyclePlugin(WithSyncHook(cycleHook{before: before})))
		_, err := ctrl.HandlePush(ctx, &PushRequest{NodeID: "a", Changes: changes})
		return err
	}
	const refused = "crdt: list delete missing node_id"

	require.NoError(t, push(func(*ChangeRecord) *ChangeRecord { return &good }, bad), "the hook mended it")
	require.EqualError(t, push(func(*ChangeRecord) *ChangeRecord { return &bad }, good), "crdt: change[0]: "+refused)
	require.EqualError(t, push(func(c *ChangeRecord) *ChangeRecord {
		if c.HLC.Timestamp == 1 {
			return nil
		}
		return c
	}, good, good, bad), "crdt: change[2]: "+refused)
}

// A merge plugin may skip a change or bring its own state, so with one the op
// is checked only when it is about to be merged.
type cycleMergePlugin struct {
	BaseCRDTPlugin
	before func(*FieldState) *FieldState
}

func (cycleMergePlugin) Name() string { return "cycle" }

func (p cycleMergePlugin) BeforeMerge(_ context.Context, ev *MergeEvent) (*FieldState, error) {
	return p.before(ev.Remote), nil
}

func TestHandlePush_MergePluginsSeeMalformedListOps(t *testing.T) {
	ctx := context.Background()
	bad := orderChange(TypeList, 5, "a")
	good := orderList(1, "a", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"ok"`)})
	replacement := foldOrder(t, []ChangeRecord{good})
	push := func(before func(*FieldState) *FieldState, changes ...ChangeRecord) (*PushResponse, error) {
		ctrl := NewSyncController(cyclePlugin(), WithControllerPlugin(cycleMergePlugin{before: before}))
		return ctrl.HandlePush(ctx, &PushRequest{NodeID: "a", Changes: changes})
	}

	resp, err := push(func(*FieldState) *FieldState { return nil }, bad)
	require.NoError(t, err)
	assert.Equal(t, 0, resp.Merged)
	resp, err = push(func(*FieldState) *FieldState { return replacement }, bad)
	require.NoError(t, err)
	assert.Equal(t, 1, resp.Merged)

	var none *PluginChain
	assert.False(t, none.interceptsMerge())
	_, err = push(func(fs *FieldState) *FieldState { return fs }, good, bad)
	require.EqualError(t, err, "crdt: change[1]: crdt: list change missing list_op")
	require.ErrorIs(t, err, ErrPushRejected)

	// The index counts the changes that the plugin skipped too.
	_, err = push(func(fs *FieldState) *FieldState {
		if fs.HLC.Timestamp == 1 {
			return nil
		}
		return fs
	}, good, good, bad)
	require.EqualError(t, err, "crdt: change[2]: crdt: list change missing list_op")
}

type namedPlugin struct{}

func (namedPlugin) Name() string { return "named" }

// A plugin that has no say in merges leaves the check where it was: before
// anything merges.
func TestHandlePush_OtherPluginsDoNotDelayTheListCheck(t *testing.T) {
	ctx := context.Background()
	plugin := cyclePlugin()
	ctrl := NewSyncController(plugin, WithControllerPlugin(namedPlugin{}))
	good := orderList(1, "a", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"ok"`)})
	_, err := ctrl.HandlePush(ctx, &PushRequest{NodeID: "a", Changes: []ChangeRecord{good, orderChange(TypeList, 5, "a")}})
	require.ErrorIs(t, err, ErrPushRejected)
	state, err := plugin.metadata.ReadState(ctx, "t", "1")
	require.NoError(t, err)
	assert.Empty(t, state.Fields)
}

// Nothing recurses, so a long chain of appends cannot run out of stack either.
func TestListCycle_LongChain(t *testing.T) {
	const n = 200000
	l := NewRGAListState()
	parent := HLC{}
	for i := 1; i <= n; i++ {
		id := applyHLC(int64(i), "a")
		require.NoError(t, l.Insert(i, parent, "a", id))
		parent = id
	}
	ids := l.NodeIDs()
	require.Len(t, ids, n)
	assert.Equal(t, applyHLC(1, "a"), ids[0])
	assert.Equal(t, parent, ids[n-1])
}

func TestListCycle_GoldenFixture(t *testing.T) {
	const path = "testdata/list_cycle_golden.json"
	g := cycleGolden{States: cycleStates()}
	for i := range g.States {
		c := &g.States[i]
		stored := reloadList(t, c.State)
		c.Value = append([]json.RawMessage{}, stored.Elements()...)
		c.IDs = append([]HLC{}, stored.NodeIDs()...)
	}
	for message, change := range badListOps() {
		g.Refused = append(g.Refused, cycleChange{Change: change, Error: message})
	}
	sort.Slice(g.Refused, func(i, j int) bool { return g.Refused[i].Error < g.Refused[j].Error })
	want := mustJSON(t, g) + "\n"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(path, []byte(want), 0o644))
	}
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.True(t, string(got) == want, "%s is out of date: if the change is meant, run with UPDATE_GOLDEN=1", path)
}

// A state can come from Go code or from another codec, and then no
// UnmarshalJSON has dropped its nulls.
func TestListCycle_NullNodesWithoutJSON(t *testing.T) {
	id := applyHLC(1, "a")
	load := func() *RGAListState {
		return &RGAListState{Nodes: map[string]*RGANode{
			"gone":         nil,
			rgaNodeKey(id): {ID: id, NodeID: "a", Value: json.RawMessage(`"a"`)},
		}}
	}
	want := []json.RawMessage{json.RawMessage(`"a"`)}
	other := &RGAListState{Nodes: map[string]*RGANode{"gone": {ID: applyHLC(2, "b"), Value: json.RawMessage(`"b"`)}}}

	l := load()
	assert.Equal(t, want, l.Elements())
	assert.Equal(t, want, l.Elements(), "the cached read matches the first")
	assert.Equal(t, 1, l.Len())
	assert.Zero(t, l.Compact(applyHLC(100, "z")))
	l.Delete(id)
	assert.Equal(t, 1, l.Compact(applyHLC(100, "z")))

	assert.Equal(t, want, MergeList(load(), load()).Elements())
	assert.Equal(t, 2, MergeList(load(), other).Len())
	assert.Equal(t, 2, MergeList(other, load()).Len())

	// Keys that are the id of a null node.
	null := &RGAListState{Nodes: map[string]*RGANode{rgaNodeKey(id): nil}}
	null.Delete(id)
	null.Move(id, HLC{}, "a", applyHLC(3, "a"))
	assert.Empty(t, null.Elements())

	empty := ListFromFieldState(&FieldState{Type: TypeList, ListState: &RGAListState{}})
	require.NoError(t, empty.Insert("first", HLC{}, "a", id))
	assert.Equal(t, 1, empty.Len())

	// A node that goes missing after a read has cached the order.
	read := load()
	assert.Equal(t, want, read.Elements())
	read.Nodes[rgaNodeKey(id)] = nil
	assert.Empty(t, read.Elements())
}

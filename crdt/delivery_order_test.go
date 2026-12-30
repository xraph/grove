package crdt

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Devices send edits late, twice and in any order. These tests fold the same
// edits in different orders and expect one result.

func orderChange(typ CRDTType, ts int64, node string) ChangeRecord {
	return ChangeRecord{
		Table: "t", PK: "1", Field: "f", CRDTType: typ,
		HLC: applyHLC(ts, node), NodeID: node,
	}
}

func orderList(ts int64, node string, op ListOp) ChangeRecord {
	c := orderChange(TypeList, ts, node)
	c.ListOp = &op
	return c
}

func orderDocSet(ts int64, node, path, value string) ChangeRecord {
	c := orderChange(TypeDocument, ts, node)
	c.Value = json.RawMessage(fmt.Sprintf(`{"path":%q,"value":%s}`, path, value))
	return c
}

func orderDocDelete(ts int64, node, path string) ChangeRecord {
	c := orderChange(TypeDocument, ts, node)
	c.Value = json.RawMessage(fmt.Sprintf(`{"path":%q}`, path))
	c.Tombstone = true
	return c
}

func foldOrder(t testing.TB, changes []ChangeRecord) *FieldState {
	t.Helper()
	var fs *FieldState
	for i := range changes {
		out, err := ApplyChange(nil, fs, &changes[i])
		require.NoError(t, err)
		fs = out
	}
	return fs
}

// permutations calls fn with every order of changes.
func permutations(changes []ChangeRecord, fn func([]ChangeRecord)) {
	var walk func(int)
	p := append([]ChangeRecord(nil), changes...)
	walk = func(i int) {
		if i == len(p) {
			fn(append([]ChangeRecord(nil), p...))
			return
		}
		for j := i; j < len(p); j++ {
			p[i], p[j] = p[j], p[i]
			walk(i + 1)
			p[i], p[j] = p[j], p[i]
		}
	}
	walk(0)
}

func listValues(fs *FieldState) []string {
	elements := ListFromFieldState(fs).Elements()
	out := make([]string, 0, len(elements))
	for _, e := range elements {
		out = append(out, string(e))
	}
	return out
}

func mustJSON(t testing.TB, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

func storedRoundTrip(t testing.TB, fs *FieldState) *FieldState {
	t.Helper()
	var out FieldState
	require.NoError(t, json.Unmarshal([]byte(mustJSON(t, fs)), &out))
	return &out
}

func TestDeliveryOrder_ListDeleteBeforeInsert(t *testing.T) {
	ops := []ChangeRecord{
		orderList(1, "s", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"a"`)}),
		orderList(2, "s", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"b"`), ParentID: applyHLC(1, "s")}),
		orderList(3, "s", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"c"`), ParentID: applyHLC(2, "s")}),
		orderList(4, "x", ListOp{Op: ListOpDelete, NodeID: applyHLC(2, "s")}),
	}
	want := mustJSON(t, foldOrder(t, ops))
	permutations(ops, func(p []ChangeRecord) {
		fs := foldOrder(t, p)
		assert.Equal(t, []string{`"a"`, `"c"`}, listValues(fs))
		assert.JSONEq(t, want, mustJSON(t, fs))
	})
}

func TestDeliveryOrder_ListMoveBeforeInsert(t *testing.T) {
	// a, b, c; b moves behind c, so b's old place is a tombstone c hangs on.
	ops := []ChangeRecord{
		orderList(1, "s", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"a"`)}),
		orderList(2, "s", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"b"`), ParentID: applyHLC(1, "s")}),
		orderList(3, "s", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"c"`), ParentID: applyHLC(2, "s")}),
		orderList(4, "x", ListOp{Op: ListOpMove, NodeID: applyHLC(2, "s"), ParentID: applyHLC(3, "s"), Value: json.RawMessage(`"b"`)}),
	}
	want := mustJSON(t, foldOrder(t, ops))
	permutations(ops, func(p []ChangeRecord) {
		fs := foldOrder(t, p)
		assert.Equal(t, []string{`"a"`, `"c"`, `"b"`}, listValues(fs))
		assert.JSONEq(t, want, mustJSON(t, fs))
	})
}

func TestDeliveryOrder_TwoDevicesDeleteBeforeInsert(t *testing.T) {
	ops := []ChangeRecord{
		orderList(1, "s", ListOp{Op: ListOpInsert, Value: json.RawMessage(`null`)}),
		orderList(2, "x", ListOp{Op: ListOpDelete, NodeID: applyHLC(1, "s")}),
		orderList(3, "y", ListOp{Op: ListOpDelete, NodeID: applyHLC(1, "s")}),
	}
	want := mustJSON(t, foldOrder(t, ops))
	permutations(ops, func(p []ChangeRecord) {
		assert.JSONEq(t, want, mustJSON(t, foldOrder(t, p)))
	})
}

func TestMergeList_StoredPlaceholderTakesTheRealNode(t *testing.T) {
	// What v1.10.3 stored after a delete arrived before its insert, and the
	// insert was then thrown away: b sits at the head, so c does too.
	stored := `{"type":"list","hlc":{"ts":"4","c":0,"node":"x"},"node_id":"x","value":["c","a"],"list_state":{"nodes":{
		"HLC{ts:1 c:0 node:s}":{"id":{"ts":"1","c":0,"node":"s"},"node_id":"s","parent_id":{"ts":"0","c":0,"node":""},"value":"a"},
		"HLC{ts:2 c:0 node:s}":{"id":{"ts":"2","c":0,"node":"s"},"node_id":"x","parent_id":{"ts":"0","c":0,"node":""},"value":null,"tombstone":true},
		"HLC{ts:3 c:0 node:s}":{"id":{"ts":"3","c":0,"node":"s"},"node_id":"s","parent_id":{"ts":"2","c":0,"node":"s"},"value":"c"}}}}`
	var fs FieldState
	require.NoError(t, json.Unmarshal([]byte(stored), &fs))
	assert.Equal(t, []string{`"c"`, `"a"`}, listValues(&fs), "reads as it did")

	// Any copy of the insert repairs it: the op again, or a peer's state.
	ins := orderList(2, "s", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"b"`), ParentID: applyHLC(1, "s")})
	healed, err := ApplyChange(nil, &fs, &ins)
	require.NoError(t, err)
	assert.Equal(t, []string{`"a"`, `"c"`}, listValues(healed))

	peer := foldOrder(t, []ChangeRecord{
		orderList(1, "s", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"a"`)}), ins,
	})
	for _, pair := range [][2]*FieldState{{&fs, peer}, {peer, &fs}} {
		merged, err := NewMergeEngine().MergeField(pair[0], pair[1])
		require.NoError(t, err)
		assert.Equal(t, []string{`"a"`, `"c"`}, listValues(merged))
	}
}

func TestMergeList_OldPlaceholdersSettle(t *testing.T) {
	// Older versions stored the deleting node as the placeholder's creator.
	// Two peers holding different names must agree after one exchange.
	id := applyHLC(2, "s")
	state := func(creator string) *RGAListState {
		l := NewRGAListState()
		l.Nodes[rgaNodeKey(id)] = &RGANode{ID: id, NodeID: creator, Tombstone: true, Value: json.RawMessage("null")}
		return l
	}
	x, s := state("x"), state("s")
	want := mustJSON(t, MergeList(x, s))
	assert.Equal(t, want, mustJSON(t, MergeList(s, x)))
	assert.Equal(t, want, mustJSON(t, MergeList(MergeList(x, s), x)))
}

func TestDocumentCRDT_ResolveNestedPathWins(t *testing.T) {
	for i := 0; i < 200; i++ {
		d := NewDocumentCRDTState()
		require.NoError(t, d.SetField("a", 5, applyHLC(1, "x"), "x"))
		require.NoError(t, d.SetField("a.b", 1, applyHLC(2, "y"), "y"))
		// An object at the parent keeps its other keys.
		require.NoError(t, d.SetField("o", map[string]any{"k": 1, "b": 0}, applyHLC(9, "x"), "x"))
		require.NoError(t, d.SetField("o.b", 2, applyHLC(2, "y"), "y"))
		require.NoError(t, d.SetField("o-z", 3, applyHLC(2, "y"), "y"))
		require.JSONEq(t, `{"a":{"b":1},"o":{"k":1,"b":2},"o-z":3}`, mustJSON(t, d.Resolve()))
		require.Equal(t, []string{"a", "a.b", "o", "o-z", "o.b"}, d.Paths())
	}
}

func TestDeliveryOrder_DocumentDelete(t *testing.T) {
	cases := []struct {
		name string
		ops  []ChangeRecord
		want string
	}{
		{"older edit inside", []ChangeRecord{
			orderDocSet(1, "s", "addr", `"x"`),
			orderDocDelete(5, "ann", "addr"),
			orderDocSet(3, "bob", "addr.city", `"Oslo"`),
		}, `{}`},
		{"no value at the deleted key itself", []ChangeRecord{
			orderDocSet(1, "s", "addr.zip", `"0150"`),
			orderDocSet(3, "bob", "addr.city", `"Oslo"`),
			orderDocDelete(5, "ann", "addr"),
		}, `{}`},
		{"older edit of the key itself", []ChangeRecord{
			orderDocSet(3, "bob", "addr", `"x"`),
			orderDocDelete(5, "ann", "addr"),
		}, `{}`},
		{"newer edit inside stays", []ChangeRecord{
			orderDocSet(1, "s", "addr", `"x"`),
			orderDocDelete(5, "ann", "addr"),
			orderDocSet(7, "bob", "addr.city", `"Oslo"`),
			orderDocSet(2, "bob", "address", `"y"`),
		}, `{"addr":{"city":"Oslo"},"address":"y"}`},
		{"two deletes, one inside the other", []ChangeRecord{
			orderDocDelete(5, "ann", "addr"),
			orderDocDelete(8, "bob", "addr.city"),
			orderDocSet(7, "cat", "addr.city", `"Oslo"`),
			orderDocSet(6, "cat", "addr.zip", `"0150"`),
		}, `{"addr":{"zip":"0150"}}`},
		{"outer delete is the newer one", []ChangeRecord{
			orderDocDelete(8, "ann", "addr"),
			orderDocDelete(5, "bob", "addr.city"),
			orderDocSet(7, "cat", "addr.city.name", `"Oslo"`),
			orderDocSet(9, "cat", "addr.zip", `"0150"`),
		}, `{"addr":{"zip":"0150"}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := mustJSON(t, foldOrder(t, tc.ops))
			permutations(tc.ops, func(p []ChangeRecord) {
				fs := foldOrder(t, p)
				assert.JSONEq(t, tc.want, mustJSON(t, DocumentFromFieldState(fs).Resolve()))
				assert.JSONEq(t, tc.want, string(fs.Value))
				assert.JSONEq(t, want, mustJSON(t, fs))
			})
		})
	}
}

func TestDeliveryOrder_DocumentDeleteSurvivesOtherDevicesRow(t *testing.T) {
	// The server keeps one row per device. Ann's delete lands in her row
	// while the value sits in Bob's, and a read merges the two.
	db := newMemShadow()
	s := newLateServer(t, db)
	set := orderDocSet(lateBase-20, "bob", "addr.city", `"Oslo"`)
	del := orderDocDelete(lateBase-10, "ann", "addr.city")
	s.push(t, set)
	s.push(t, del)

	st, err := NewMetadataStore(db).ReadState(context.Background(), "t", "1")
	require.NoError(t, err)
	assert.JSONEq(t, `{}`, mustJSON(t, DocumentFromFieldState(st.Fields["f"]).Resolve()))
}

func TestDeliveryOrder_ServerKeepsADeleteOfAnUnseenPath(t *testing.T) {
	// The delete removes nothing yet and is older than the field's clock.
	// The server must still store it, or the older edit comes back.
	db := newMemShadow()
	s := newLateServer(t, db)
	s.push(t, orderDocSet(lateBase-5, "ann", "title", `"x"`))
	s.push(t, orderDocDelete(lateBase-10, "ann", "addr"))
	s.push(t, orderDocSet(lateBase-20, "bob", "addr.city", `"Oslo"`))

	st, err := NewMetadataStore(db).ReadState(context.Background(), "t", "1")
	require.NoError(t, err)
	assert.JSONEq(t, `{"title":"x"}`, mustJSON(t, DocumentFromFieldState(st.Fields["f"]).Resolve()))
}

func TestDocumentCRDT_DeleteFieldAt(t *testing.T) {
	d := NewDocumentCRDTState()
	require.NoError(t, d.SetField("a", 1, applyHLC(1, "x"), "x"))
	require.NoError(t, d.SetField("a.b", 2, applyHLC(9, "x"), "x"))
	d.Fields["a.gone"] = nil // a stored null
	d.DeleteFieldAt("a", applyHLC(5, "y"))
	assert.Equal(t, []string{"a.b"}, d.Paths())
	d.DeleteFieldAt("a", applyHLC(3, "y"))
	assert.Equal(t, map[string]HLC{"a": applyHLC(5, "y")}, d.Deleted, "the latest delete stays")

	old := NewDocumentCRDTState()
	require.NoError(t, old.SetField("a", 1, applyHLC(1, "x"), "x"))
	merged, err := MergeDocument(d, old)
	require.NoError(t, err)
	assert.Equal(t, []string{"a.b"}, merged.Paths(), "an older state does not bring it back")
}

func TestMergeDocument_ReplacementCoversOlderDeletes(t *testing.T) {
	reset := applyHLC(6, "m")
	whole := &DocumentCRDTState{Fields: map[string]*FieldState{}, ResetHLC: &reset}
	require.NoError(t, whole.SetField("a", 1, reset, "m"))
	deletes := NewDocumentCRDTState()
	deletes.DeleteFieldAt("a", applyHLC(5, "x"))
	deletes.DeleteFieldAt("b", applyHLC(7, "x"))
	for _, pair := range [][2]*DocumentCRDTState{{whole, deletes}, {deletes, whole}} {
		merged, err := MergeDocument(pair[0], pair[1])
		require.NoError(t, err)
		assert.Equal(t, []string{"a"}, merged.Paths())
		assert.Equal(t, map[string]HLC{"b": applyHLC(7, "x")}, merged.Deleted)
	}
	// Nothing left to record is stored as nothing.
	whole.DeleteFieldAt("a", applyHLC(5, "x"))
	assert.NotContains(t, mustJSON(t, whole), "deleted")
}

func TestDocumentCRDT_StoredWithoutDeletes(t *testing.T) {
	// A state as v1.10.3 stored it reads, merges and writes back unchanged.
	stored := `{"type":"document","hlc":{"ts":"2","c":0,"node":"a"},"node_id":"a","value":{"a":{"b":1}},` +
		`"doc_state":{"fields":{"a.b":{"type":"lww","hlc":{"ts":"2","c":0,"node":"a"},"node_id":"a","value":1}}}}`
	var fs FieldState
	require.NoError(t, json.Unmarshal([]byte(stored), &fs))
	merged, err := NewMergeEngine().MergeField(&fs, storedRoundTrip(t, &fs))
	require.NoError(t, err)
	assert.Equal(t, stored, mustJSON(t, merged))
}

func TestState_CompactDropsOldPathDeletes(t *testing.T) {
	fs := foldOrder(t, []ChangeRecord{
		orderDocDelete(5, "a", "x"), orderDocDelete(10, "a", "y"), orderDocDelete(15, "a", "z"),
	})
	st := NewState("t", "1")
	st.Fields["f"] = fs
	st.Fields["bare"] = &FieldState{Type: TypeDocument}
	assert.Equal(t, 0, st.Compact(HLC{}))
	assert.Equal(t, 1, st.Compact(applyHLC(10, "a")))
	assert.Equal(t, map[string]HLC{"y": applyHLC(10, "a"), "z": applyHLC(15, "a")}, fs.DocState.Deleted)
}

// randomHistory builds the edits of three devices that see each other's work
// only when they sync. Every edit names what its device saw at that moment.
func randomHistory(t testing.TB, r *rand.Rand, typ CRDTType, edits int) []ChangeRecord {
	t.Helper()
	nodes := []string{"a", "b", "c"}
	paths := []string{"p", "p.q", "p.q.r", "p.s", "pq", "u.v"}
	var all []ChangeRecord
	seen := map[string][]ChangeRecord{}
	inc, dec := map[string]int64{}, map[string]int64{}
	for i := 0; i < edits; i++ {
		n := nodes[r.Intn(len(nodes))]
		if r.Intn(3) == 0 {
			seen[n] = append([]ChangeRecord(nil), all...)
		}
		c := orderChange(typ, int64(i+1), n)
		st := foldOrder(t, seen[n])
		v := json.RawMessage(mustJSON(t, string(rune('p'+r.Intn(4)))))
		switch typ {
		case TypeLWW:
			c.Value = v
		case TypeCounter:
			if r.Intn(2) == 0 {
				inc[n] += int64(r.Intn(4))
			} else {
				dec[n] += int64(r.Intn(4))
			}
			c.CounterDelta = &CounterDelta{Increment: inc[n], Decrement: dec[n]}
		case TypeSet:
			c.SetOp = &SetOperation{Op: SetOpAdd, Elements: json.RawMessage("[" + string(v) + "]")}
			if r.Intn(2) == 0 {
				c.SetOp.Op = SetOpRemove
				// Never nil: a device that saw no add says so with an
				// empty slice. nil means the legacy time-based remove.
				c.SetOp.Tags = []Tag{}
				if st != nil {
					c.SetOp.Tags = append(c.SetOp.Tags, st.SetState.Entries[string(v)]...)
				}
			}
		case TypeList:
			c.ListOp = &ListOp{Op: ListOpInsert, Value: v}
			if st == nil {
				break
			}
			ids := st.ListState.NodeIDs()
			if len(ids) == 0 {
				break
			}
			at := ids[r.Intn(len(ids))]
			c.ListOp.ParentID = ids[r.Intn(len(ids))]
			switch r.Intn(5) {
			case 0, 1:
				c.ListOp = &ListOp{Op: ListOpDelete, NodeID: at}
			case 2:
				if at != c.ListOp.ParentID {
					c.ListOp.Op = ListOpMove
					c.ListOp.NodeID = at
					c.ListOp.Value = st.ListState.Nodes[rgaNodeKey(at)].Value
				}
			}
		case TypeDocument:
			p := paths[r.Intn(len(paths))]
			c = orderDocSet(int64(i+1), n, p, string(v))
			if r.Intn(3) == 0 {
				c = orderDocDelete(int64(i+1), n, p)
			}
		}
		all = append(all, c)
		seen[n] = append(seen[n], c)
	}
	return all
}

// orderResult is what must match between orders: the whole stored state, or
// for a set its elements, because a set keeps an element's tags in arrival
// order.
func orderResult(t testing.TB, fs *FieldState) string {
	t.Helper()
	if fs.Type != TypeSet {
		return mustJSON(t, fs)
	}
	els := fs.SetState.Elements()
	sort.Slice(els, func(i, j int) bool { return string(els[i]) < string(els[j]) })
	return mustJSON(t, els)
}

func TestDeliveryOrder_RandomHistories(t *testing.T) {
	for _, typ := range []CRDTType{TypeLWW, TypeCounter, TypeSet, TypeList, TypeDocument} {
		t.Run(string(typ), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewSource(7))
			for h := 0; h < 300; h++ {
				all := randomHistory(t, r, typ, 12)
				want := orderResult(t, foldOrder(t, all))
				for k := 0; k < 5; k++ {
					p := append([]ChangeRecord(nil), all...)
					p = append(p, all[r.Intn(len(all))], all[r.Intn(len(all))])
					r.Shuffle(len(p), func(i, j int) { p[i], p[j] = p[j], p[i] })
					require.Equal(t, want, orderResult(t, foldOrder(t, p)), "history %d, order %d", h, k)

					// Two devices each fold a part, store it, and merge states.
					cut := 1 + r.Intn(len(p)-1)
					left := storedRoundTrip(t, foldOrder(t, p[:cut]))
					right := storedRoundTrip(t, foldOrder(t, p[cut:]))
					for _, pair := range [][2]*FieldState{{left, right}, {right, left}} {
						merged, err := NewMergeEngine().MergeField(pair[0], pair[1])
						require.NoError(t, err)
						require.Equal(t, want, orderResult(t, merged), "history %d, order %d, states", h, k)
					}
				}
			}
		})
	}
}

// orderGolden is one history of testdata/delivery_order_golden.json, which
// crdt-js and crdt-dart replay to prove they reach Go's result.
type orderGolden struct {
	Name    string         `json:"name"`
	Changes []ChangeRecord `json:"changes"`
	// Orders are arrival orders, as indexes into Changes. Some repeat.
	Orders [][]int `json:"orders"`
	// State is the list or document state every order ends in.
	State json.RawMessage `json:"state"`
	// Value is what a reader sees: list elements, set elements or a document.
	Value json.RawMessage `json:"value"`
}

func orderGoldens(t *testing.T) []orderGolden {
	t.Helper()
	r := rand.New(rand.NewSource(11))
	build := func(name string, changes []ChangeRecord) orderGolden {
		g := orderGolden{Name: name, Changes: changes}
		for k := 0; k < 4; k++ {
			order := r.Perm(len(changes))
			order = append(order, r.Intn(len(changes)))
			g.Orders = append(g.Orders, order)
		}
		fs := foldOrder(t, changes)
		g.Value = fs.Value
		switch fs.Type {
		case TypeList:
			g.State = json.RawMessage(mustJSON(t, fs.ListState))
		case TypeDocument:
			g.State = json.RawMessage(mustJSON(t, fs.DocState))
		}
		return g
	}
	ins := func(ts, parent int64, v string) ChangeRecord {
		op := ListOp{Op: ListOpInsert, Value: json.RawMessage(v)}
		if parent > 0 {
			op.ParentID = applyHLC(parent, "s")
		}
		return orderList(ts, "s", op)
	}
	out := []orderGolden{
		build("list_delete_before_insert", []ChangeRecord{
			ins(1, 0, `"a"`), ins(2, 1, `"b"`), ins(3, 2, `"c"`),
			orderList(4, "x", ListOp{Op: ListOpDelete, NodeID: applyHLC(2, "s")}),
		}),
		build("document_value_at_a_parent_of_a_value", []ChangeRecord{
			orderDocSet(1, "x", "a", `5`), orderDocSet(2, "y", "a.b", `1`),
			orderDocSet(9, "x", "o", `{"b":0,"k":1}`), orderDocSet(2, "z", "o.b", `2`),
		}),
		build("document_delete_before_an_older_edit_inside", []ChangeRecord{
			orderDocSet(1, "s", "addr", `"x"`), orderDocDelete(5, "ann", "addr"),
			orderDocSet(3, "bob", "addr.city", `"Oslo"`),
		}),
	}
	for _, typ := range []CRDTType{TypeSet, TypeList, TypeDocument} {
		for i := 0; i < 12; i++ {
			out = append(out, build(fmt.Sprintf("random_%s_%d", typ, i), randomHistory(t, r, typ, 12)))
		}
	}
	return out
}

func TestDeliveryOrder_GoldenFixture(t *testing.T) {
	const path = "testdata/delivery_order_golden.json"
	want := mustJSON(t, orderGoldens(t)) + "\n"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(path, []byte(want), 0o644))
	}
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.True(t, string(got) == want, "%s is out of date: if the change is meant, run with UPDATE_GOLDEN=1", path)
}

func TestApplyChange_Rejects(t *testing.T) {
	doc := func(value string) ChangeRecord {
		c := orderChange(TypeDocument, 1, "a")
		c.Value = json.RawMessage(value)
		return c
	}
	badSet := orderChange(TypeSet, 1, "a")
	badSet.SetOp = &SetOperation{Op: SetOpAdd, Elements: json.RawMessage(`{`)}
	oddSet := orderChange(TypeSet, 1, "a")
	oddSet.SetOp = &SetOperation{Op: "toggle"}
	carrier := orderChange(TypeList, 1, "a")
	carrier.State = &FieldState{Type: TypeSet}
	emptyText := orderChange(TypeText, 1, "a")
	emptyText.TextOp = &TextOp{Op: TextOpInsert}
	for want, c := range map[string]ChangeRecord{
		"document change missing value": doc(``),
		"document change value":         doc(`[1]`),
		"document change missing path":  doc(`{"value":1}`),
		"list change missing list_op":   orderChange(TypeList, 1, "a"),
		`unknown list op "swap"`:        orderList(1, "a", ListOp{Op: "swap"}),
		"set change missing set_op":     orderChange(TypeSet, 1, "a"),
		"set_op elements":               badSet,
		`unknown set op "toggle"`:       oddSet,
		"counter change missing":        orderChange(TypeCounter, 1, "a"),
		"text change missing text_op":   orderChange(TypeText, 1, "a"),
		"insert":                        emptyText,
		"apply unknown type":            orderChange("odd", 1, "a"),
		"carries set state":             carrier,
	} {
		_, err := ApplyChange(nil, nil, &c)
		assert.ErrorContains(t, err, want)
	}
	_, err := ApplyChange(nil, nil, nil)
	assert.ErrorContains(t, err, "nil change")
}

func TestApplyChange_LateTextOpKeepsTheNewerClock(t *testing.T) {
	text := func(ts int64, node string) ChangeRecord {
		c := orderChange(TypeText, ts, node)
		c.TextOp = &TextOp{Op: TextOpInsert, Origin: c.HLC, Content: node}
		return c
	}
	fs := foldOrder(t, []ChangeRecord{text(5, "ann"), text(2, "bob")})
	assert.Equal(t, applyHLC(5, "ann"), fs.HLC)
	assert.Equal(t, "ann", fs.NodeID)
	assert.Equal(t, "annbob", fs.TextState.Value())
}

func TestMergeDocument_MixedTypesAtOnePath(t *testing.T) {
	at := func(fs *FieldState) *DocumentCRDTState {
		d := NewDocumentCRDTState()
		d.SetFieldState("x", fs)
		return d
	}
	older := at(NewPNCounterState().ToFieldState(applyHLC(1, "a"), "a"))
	newer := at(NewORSetState().ToFieldState(applyHLC(2, "b"), "b"))
	for _, pair := range [][2]*DocumentCRDTState{{older, newer}, {newer, older}} {
		merged, err := MergeDocument(pair[0], pair[1])
		require.NoError(t, err)
		assert.Equal(t, TypeSet, merged.GetField("x").Type, "the higher clock wins")
	}
}

func TestDocumentCRDT_ResolveEveryType(t *testing.T) {
	d := NewDocumentCRDTState()
	at := applyHLC(1, "a")
	set := NewORSetState()
	require.NoError(t, set.Add("s", "a", at))
	list := NewRGAListState()
	require.NoError(t, list.Insert("l", HLC{}, "a", at))
	d.SetFieldState("set", set.ToFieldState(at, "a"))
	d.SetFieldState("list", list.ToFieldState(at, "a"))
	d.SetFieldState("text", &FieldState{Type: TypeText, HLC: at, Value: json.RawMessage(`"t"`)})
	d.SetFieldState("none", nil)
	for _, typ := range []CRDTType{TypeCounter, TypeSet, TypeList, TypeText} {
		d.SetFieldState("empty_"+string(typ), &FieldState{Type: typ, HLC: at})
	}
	assert.JSONEq(t, `{"set":["s"],"list":["l"],"text":"t","none":null,
		"empty_counter":0,"empty_set":[],"empty_list":[],"empty_text":null}`, mustJSON(t, d.Resolve()))
}

func TestFieldStates_ValuesThatCannotEncode(t *testing.T) {
	at := applyHLC(1, "a")
	d, l := NewDocumentCRDTState(), NewRGAListState()
	assert.Error(t, d.SetField("x", make(chan int), at, "a"))
	assert.Error(t, l.Insert(make(chan int), HLC{}, "a", at))

	l.Nodes[rgaNodeKey(at)] = &RGANode{ID: at, Value: json.RawMessage(`{`)}
	assert.Nil(t, l.ToFieldState(at, "a"))
	d.SetFieldState("x", &FieldState{Type: TypeList, HLC: at, ListState: l})
	assert.Nil(t, d.ToFieldState(at, "a"))
}

func TestFieldStates_WithoutTypedState(t *testing.T) {
	assert.Nil(t, DocumentFromFieldState(&FieldState{Type: TypeLWW}))
	assert.Nil(t, ListFromFieldState(&FieldState{Type: TypeLWW}))
	assert.Empty(t, DocumentFromFieldState(&FieldState{Type: TypeDocument}).Fields)
	assert.Empty(t, ListFromFieldState(&FieldState{Type: TypeList}).Nodes)
}

func TestCompact_ZeroHorizonAndSingleFragment(t *testing.T) {
	assert.Equal(t, 0, NewORSetState().Compact(HLC{}))
	txt := NewTextState()
	assert.Equal(t, 0, txt.Compact(HLC{}))
	_, err := txt.Insert(TextRef{}, "x", "a", applyHLC(1, "a"))
	require.NoError(t, err)
	assert.Equal(t, 0, txt.Compact(applyHLC(9, "a")))
}

func TestDeliveryOrder_PlaceholdersAndEqualClocks(t *testing.T) {
	// A delete whose insert never arrives names the item's creator, not the deleter.
	missing := applyHLC(2, "s")
	for _, op := range []ListOp{
		{Op: ListOpDelete, NodeID: missing},
		{Op: ListOpMove, NodeID: missing, Value: json.RawMessage(`"v"`)},
	} {
		fs := foldOrder(t, []ChangeRecord{orderList(4, "x", op)})
		assert.Equal(t, "s", fs.ListState.Nodes[rgaNodeKey(missing)].NodeID)
	}

	// A deleted null that is not at the head is a real item: a repeated delete
	// must not move it, or the items after it.
	null := json.RawMessage("null")
	ops := []ChangeRecord{
		orderList(1, "s", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"a"`)}),
		orderList(2, "s", ListOp{Op: ListOpInsert, Value: null, ParentID: applyHLC(1, "s")}),
		orderList(3, "s", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"c"`), ParentID: applyHLC(2, "s")}),
		orderList(4, "x", ListOp{Op: ListOpDelete, NodeID: applyHLC(2, "s")}),
		orderList(5, "y", ListOp{Op: ListOpDelete, NodeID: applyHLC(2, "s")}),
	}
	permutations(ops, func(p []ChangeRecord) {
		assert.Equal(t, []string{`"a"`, `"c"`}, listValues(foldOrder(t, p)))
	})

	// A live null at the head keeps its creator.
	l := NewRGAListState()
	l.Nodes[rgaNodeKey(missing)] = &RGANode{ID: missing, NodeID: "other", Value: null}
	assert.Equal(t, "other", MergeList(l, l).Nodes[rgaNodeKey(missing)].NodeID)

	// "Older than the delete" is strict: a write at the delete's own clock stays.
	for _, path := range []string{"p", "p.q"} {
		del, set := orderDocDelete(5, "a", "p"), orderDocSet(5, "a", path, `1`)
		permutations([]ChangeRecord{del, set}, func(p []ChangeRecord) {
			assert.Equal(t, []string{path}, foldOrder(t, p).DocState.Paths())
		})
	}
	// A replacement at the delete's own clock covers the record.
	at := applyHLC(5, "a")
	assert.Nil(t, mergeDeletes(&at, map[string]HLC{"p": at}, nil))
}

// The metadata store keeps a row per device, so a compacted field has to
// replace all of them, past the table's highest cursor: see the contract in
// compact.go.
func TestCompact_ReplacingEveryStoredRowKeepsTheDelete(t *testing.T) {
	for name, changes := range map[string][]ChangeRecord{
		"document path": {
			orderDocSet(lateBase-20, "bob", "addr.city", `"Oslo"`),
			orderDocDelete(lateBase-10, "ann", "addr"),
			orderDocSet(lateBase-5, "bob", "name", `"new"`),
		},
		"list item": {
			orderList(lateBase-20, "bob", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"x"`)}),
			orderList(lateBase-10, "ann", ListOp{Op: ListOpDelete, NodeID: applyHLC(lateBase-20, "bob")}),
			orderList(lateBase-5, "bob", ListOp{Op: ListOpInsert, Value: json.RawMessage(`"new"`)}),
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			db := newMemShadow()
			s := newLateServer(t, db)
			s.push(t, changes[:2]...)
			carol := newReplica("carol")
			carol.pull(t, s, "t")
			s.push(t, changes[2]) // newer than the horizon, and Carol has not pulled it

			ms := NewMetadataStore(db)
			st, err := ms.ReadState(ctx, "t", "1")
			require.NoError(t, err)
			want := string(st.Fields["f"].Value)
			require.Contains(t, want, "new")
			require.Equal(t, 1, st.Compact(applyHLC(lateBase-8, "z")))
			cursor, err := ms.maxCursor(ctx, "t")
			require.NoError(t, err)
			for _, node := range []string{"ann", "bob"} {
				row := *st.Fields["f"]
				row.NodeID = node
				cursor.Counter++
				require.NoError(t, ms.WriteFieldStateAt(ctx, "t", "1", "f", &row, cursor))
			}

			carol.pull(t, s, "t")
			st, err = ms.ReadState(ctx, "t", "1")
			require.NoError(t, err)
			assert.Equal(t, want, string(st.Fields["f"].Value))
			got := carol.fields[fieldKey("t", "1", "f")]
			if d := got.DocState; d != nil {
				assert.JSONEq(t, want, mustJSON(t, d.Resolve()))
			} else {
				assert.Equal(t, []string{`"new"`}, listValues(got))
			}
			if d := st.Fields["f"].DocState; d != nil {
				assert.Empty(t, d.Deleted)
			}
		})
	}
}

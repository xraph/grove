package crdt

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/xraph/grove/hook"
)

const (
	misplacedHead = `{"ts":"0","c":0,"node":""}`
	misplacedKey  = `HLC{ts:1 c:0 node:a}`
)

func misplacedNode(ts, parent int, value, rest string) string {
	at := func(ts int) string {
		if ts == 0 {
			return misplacedHead
		}
		return fmt.Sprintf(`{"ts":"%d","c":0,"node":"a"}`, ts)
	}
	return fmt.Sprintf(`{"id":%s,"node_id":"a","parent_id":%s,"value":%s%s}`, at(ts), at(parent), value, rest)
}

func misplacedFrag(ts, start int, content string) string {
	return fmt.Sprintf(`{"origin":{"ts":"%d","c":0,"node":"a"},"start":%d,"content":%q,"length":%d,"parent":{"origin":%s,"offset":0}}`,
		ts, start, content, len(content), misplacedHead)
}

// A state as a peer can send it: with parts missing, null, or under a key that
// is not theirs. Servers up to v1.10.6 store it and send it on as it is.
var malformedStates = []struct {
	name, typ, body string
	value           string // what every client shows
}{
	{"set empty", "set", `"set_state":{}`, `[]`},
	{"set null maps", "set", `"set_state":{"entries":null,"removed":null}`, `[]`},
	{"set null tags", "set", `"set_state":{"entries":{"\"a\"":null,"\"b\"":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}]}}`, `["b"]`},
	{"set null removed", "set", `"set_state":{"entries":{"\"b\"":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}]},"removed":null}`, `["b"]`},
	{"set null tags only", "set", `"set_state":{"entries":{"\"a\"":null},"removed":{}}`, `[]`},
	{"set empty tags", "set", `"set_state":{"entries":{"\"a\"":[],"\"b\"":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}]},"removed":{}}`, `["b"]`},
	{"set with a removed element next to a damaged one", "set", `"set_state":{"entries":{"\"a\"":null,"\"gone\"":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}]},"removed":{"\"gone\"|a:HLC{ts:1 c:0 node:a}":true}}`, `[]`},
	{"counter empty", "counter", `"counter_state":{}`, `0`},
	{"counter null inc", "counter", `"counter_state":{"inc":null,"dec":{"a":2}}`, `-2`},
	{"counter null dec", "counter", `"counter_state":{"inc":{"a":2},"dec":null}`, `2`},
	{"document empty", "document", `"doc_state":{}`, `{}`},
	{"document null fields", "document", `"doc_state":{"fields":null}`, `{}`},
	{"document null field", "document", `"doc_state":{"fields":{"gone":null,"p":{"type":"lww","hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a","value":1}}}`, `{"p":1}`},
	{"document with a set", "document", nestedMalformed("set", `"set_state":{}`), `{"p":[]}`},
	{"document with a counter", "document", nestedMalformed("counter", `"counter_state":{}`), `{"p":0}`},
	{"document in a document", "document", nestedMalformed("document", `"doc_state":{"fields":{"q":null}}`), `{"p":{}}`},
	{"document with a field of an unknown type", "document", `"doc_state":{"fields":{"p":{"type":"lww","hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a","value":1},"q":{"type":"zz","hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a","value":1}}}`, `{"p":1}`},
	{"document with a field of no type", "document", nestedMalformed("", `"value":1`), `{"p":1}`},
	{"document with a text without a state", "document", nestedMalformed("text", `"value":"raw"`), `{"p":""}`},
	{"document with a document without a state", "document", nestedMalformed("document", `"value":{"raw":1}`), `{"p":{}}`},
	{"document with a list without a state", "document", nestedMalformed("list", `"value":["raw"]`), `{"p":[]}`},
	{"document nested too deep", "document", deepDocument(maxDocumentDepth + 1), strings.Repeat(`{"p":`, maxDocumentDepth-1) + `{}` + strings.Repeat(`}`, maxDocumentDepth-1)},
	{"set keys that are not JSON", "set", `"set_state":{"entries":{"not json":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}],"":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}],` +
		`"constructor":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}],"__proto__":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}],"\"b\"":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}]},"removed":{}}`, `["b"]`},
	{"document with a set key that is not JSON", "document", nestedMalformed("set", `"set_state":{"entries":{"x":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}]},"removed":{}}`), `{"p":[]}`},
	{"list with one id twice, one below the other", "list", `"list_state":{"nodes":{"k1":` + misplacedNode(1, 0, `"x"`, "") + `,"k2":` + misplacedNode(1, 1, `"y"`, "") + `}}`, `["x"]`},
	{"list with an old key", "list", `"list_state":{"nodes":{"1:0:a":` + misplacedNode(1, 0, `"x"`, "") + `,"HLC{ts:2 c:0 node:a}":` + misplacedNode(2, 1, `"y"`, "") + `}}`, `["x","y"]`},
	{"list with a copy under another key", "list", `"list_state":{"nodes":{"A":` + misplacedNode(1, 0, `"copy"`, "") + `,"` + misplacedKey + `":` + misplacedNode(1, 0, `"own"`, "") + `}}`, `["own"]`},
	{"list with a deleted copy", "list", `"list_state":{"nodes":{"` + misplacedKey + `":` + misplacedNode(1, 0, `"x"`, "") + `,"z":` + misplacedNode(1, 0, `"x"`, `,"tombstone":true`) + `}}`, `[]`},
	{"list where only the copy has the value", "list", `"list_state":{"nodes":{"` + misplacedKey + `":` + misplacedNode(1, 0, `""`, `,"tombstone":true`) + `,"z":` + misplacedNode(1, 2, `"x"`, "") + `,"HLC{ts:2 c:0 node:a}":` + misplacedNode(2, 0, `"y"`, "") + `}}`, `["y"]`},
	{"list keys that JavaScript objects inherit", "list", `"list_state":{"nodes":{"constructor":` + misplacedNode(1, 0, `"x"`, "") + `,"__proto__":` + misplacedNode(2, 1, `"y"`, "") + `}}`, `["x","y"]`},
	{"document with a misplaced list", "document", nestedMalformed("list", `"list_state":{"nodes":{"k1":`+misplacedNode(1, 0, `"x"`, "")+`,"k2":`+misplacedNode(1, 1, `"y"`, "")+`}}`), `{"p":["x"]}`},
	{"text under another key", "text", `"text_state":{"frags":{"constructor":[` + misplacedFrag(1, 0, "abc") + `]}}`, `"abc"`},
	{"text with a copy under another key", "text", `"text_state":{"frags":{"A":[` + misplacedFrag(1, 0, "xyz") + `,` + misplacedFrag(1, 3, "def") + `],"` + misplacedKey + `":[` + misplacedFrag(1, 0, "abc") + `]}}`, `"abcdef"`},
	{"text with copies under two other keys", "text", `"text_state":{"frags":{"B":[` + misplacedFrag(1, 0, "second") + `],"A":[` + misplacedFrag(1, 0, "first") + `]}}`, `"first"`},
	{"text with two origins under one key", "text", `"text_state":{"frags":{"` + misplacedKey + `":[` + misplacedFrag(2, 0, "new") + `,` + misplacedFrag(1, 0, "old") + `]}}`, `"newold"`},
	{"list with copies under two other keys, the later first", "list", `"list_state":{"nodes":{"B":` + misplacedNode(1, 0, `"second"`, "") + `,"A":` + misplacedNode(1, 0, `"first"`, "") + `}}`, `["first"]`},
	// By bytes U+FFEE comes before the emoji. By UTF-16 units it comes after.
	{"list with copies whose keys sort differently in UTF-16", "list", `"list_state":{"nodes":{"😀":` + misplacedNode(1, 0, `"emoji"`, "") + `,"\uffee":` + misplacedNode(1, 0, `"bmp"`, "") + `}}`, `["bmp"]`},
	{"text with copies whose keys sort differently in UTF-16", "text", `"text_state":{"frags":{"😀":[` + misplacedFrag(1, 0, "emoji") + `],"\uffee":[` + misplacedFrag(1, 0, "bmp") + `]}}`, `"bmp"`},
	{"text with its own and another origin under one key, and more elsewhere", "text", `"text_state":{"frags":{"` + misplacedKey + `":[` + misplacedFrag(1, 0, "abc") + `,` + misplacedFrag(2, 0, "x") + `],"z":[` + misplacedFrag(1, 3, "def") + `]}}`, `"xabcdef"`},
	{"document with a field that does not say its type", "document", `"doc_state":{"fields":{"p":{"hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a","value":7}}}`, `{"p":7}`},
	{"document with a misplaced text", "document", nestedMalformed("text", `"text_state":{"frags":{"__proto__":[`+misplacedFrag(1, 0, "abc")+`]}}`), `{"p":"abc"}`},
}

func nestedMalformed(typ, body string) string {
	return fmt.Sprintf(`"doc_state":{"fields":{"p":{"type":%q,"hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a",%s}}}`, typ, body)
}

// deepDocument returns the state of a document with that many documents nested
// in one another, itself included, and a value in the last.
func deepDocument(levels int) string {
	body := nestedMalformed("lww", `"value":1`)
	for range levels - 1 {
		body = nestedMalformed("document", body)
	}
	return body
}

func malformedStateChange(typ, body string) string {
	return fmt.Sprintf(`{"table":"t","pk":"1","field":"f","crdt_type":%q,"hlc":{"ts":"5","c":0,"node":"a"},"node_id":"a",`+
		`"state":{"type":%q,"hlc":{"ts":"5","c":0,"node":"a"},"node_id":"a",%s}}`, typ, typ, body)
}

func malformedState(t *testing.T, typ, body string) *FieldState {
	t.Helper()
	var c ChangeRecord
	require.NoError(t, json.Unmarshal([]byte(malformedStateChange(typ, body)), &c))
	fs, err := ApplyChange(nil, nil, &c)
	require.NoError(t, err)
	return fs
}

// Older clients fail on a null in these states, so the server must not send
// one on, and its own next write to the field must not fail either.
func TestMalformedState_IsCleanOnceStored(t *testing.T) {
	for _, tc := range malformedStates {
		t.Run(tc.name, func(t *testing.T) {
			fs := malformedState(t, tc.typ, tc.body)
			assert.NotContains(t, mustJSON(t, fs), "null")

			switch fs.Type {
			case TypeSet:
				set := SetFromFieldState(fs)
				require.NoError(t, set.Add("new", "n", applyHLC(9, "n")))
				require.NoError(t, set.Remove("new"))
				assert.JSONEq(t, tc.value, elementsJSON(t, set.Elements()))
			case TypeCounter:
				counter := CounterFromFieldState(fs)
				assert.Equal(t, tc.value, mustJSON(t, counter.Value()))
				before := counter.Value()
				counter.Increment("n", 3)
				counter.Decrement("n", 1)
				assert.Equal(t, before+2, counter.Value())
			case TypeList:
				assert.JSONEq(t, tc.value, elementsJSON(t, fs.ListState.Elements()))
			case TypeText:
				assert.JSONEq(t, tc.value, mustJSON(t, fs.TextState.Value()))
			default:
				require.NoError(t, fs.DocState.SetField("new", 1, applyHLC(9, "n"), "n"))
				assert.NotNil(t, fs.DocState.GetField("new"))
			}
		})
	}
}

// The server's own app writes a field after a peer damaged it.
func TestMalformedState_OwnWriteAfterAPush(t *testing.T) {
	for _, tc := range malformedStates {
		t.Run(tc.name, func(t *testing.T) {
			p, _ := newMemPlugin(t)
			var c ChangeRecord
			require.NoError(t, json.Unmarshal([]byte(malformedStateChange(tc.typ, tc.body)), &c))
			c.Table = "notes"
			_, err := NewSyncController(p).HandlePush(t.Context(), &PushRequest{Changes: []ChangeRecord{c}, NodeID: "a"})
			require.NoError(t, err)

			own := map[string]any{"set": []string{"x"}, "counter": 7, "document": map[string]any{"x": 1}, "list": []string{"x", "z"}, "text": "own"}[tc.typ]
			qc := crdtQC(hook.OpUpdate, "1", map[string]string{"f": tc.typ})
			require.NoError(t, p.AfterMutation(t.Context(), qc, map[string]any{"f": own}, nil))

			state, err := p.Inspect(t.Context(), "notes", "1")
			require.NoError(t, err)
			assert.JSONEq(t, mustJSON(t, own), mustJSON(t, resolveFieldValue(state.Fields["f"])))
		})
	}
}

// A state that did not come from JSON can still have nil maps.
func TestMalformedState_NilMapsTakeWrites(t *testing.T) {
	set := &ORSetState{}
	require.NoError(t, set.Add("a", "n", applyHLC(1, "n")))
	require.NoError(t, set.Remove("a"))
	assert.Empty(t, set.Elements())

	counter := &PNCounterState{}
	counter.Increment("n", 3)
	counter.Decrement("n", 1)
	assert.Equal(t, int64(2), counter.Value())

	doc := &DocumentCRDTState{}
	require.NoError(t, doc.SetField("p", 1, applyHLC(1, "n"), "n"))
	assert.Equal(t, map[string]any{"p": float64(1)}, plainJSON(t, doc.Resolve()))
	doc = &DocumentCRDTState{}
	doc.SetFieldState("p", counter.ToFieldState(applyHLC(1, "n"), "n"))
	assert.Equal(t, map[string]any{"p": float64(2)}, plainJSON(t, doc.Resolve()))
}

func TestMalformedState_WrongTypesAreErrors(t *testing.T) {
	assert.Error(t, json.Unmarshal([]byte(`{"entries":1}`), &ORSetState{}))
	assert.Error(t, json.Unmarshal([]byte(`{"inc":1}`), &PNCounterState{}))
	assert.Error(t, json.Unmarshal([]byte(`{"fields":1}`), &DocumentCRDTState{}))
}

// Nothing a document state holds besides its fields is lost on the way in.
func TestMalformedState_KeepsTheRestOfADocument(t *testing.T) {
	const stored = `{"fields":{},"reset_hlc":{"ts":"3","c":1,"node":"a"},"deleted":{"p":{"ts":"4","c":0,"node":"b"}}}`
	var doc DocumentCRDTState
	require.NoError(t, json.Unmarshal([]byte(stored), &doc))
	assert.JSONEq(t, stored, mustJSON(t, &doc))
}

func plainJSON(t *testing.T, v any) any {
	t.Helper()
	var out any
	require.NoError(t, json.Unmarshal([]byte(mustJSON(t, v)), &out))
	return out
}

func elementsJSON(t *testing.T, elements []json.RawMessage) string {
	t.Helper()
	if len(elements) == 0 {
		return `[]`
	}
	return mustJSON(t, elements)
}

type malformedStateGolden struct {
	Name string `json:"name"`
	// Change is raw, because decoding it already drops what is damaged.
	Change json.RawMessage `json:"change"`
	Value  json.RawMessage `json:"value"`
	// Stored is the field as this server sends it on.
	Stored json.RawMessage `json:"stored"`
}

func TestMalformedState_GoldenFixture(t *testing.T) {
	const path = "testdata/malformed_state_golden.json"
	goldens := make([]malformedStateGolden, 0, len(malformedStates))
	for _, tc := range malformedStates {
		goldens = append(goldens, malformedStateGolden{
			Name:   tc.name,
			Change: json.RawMessage(malformedStateChange(tc.typ, tc.body)),
			Value:  json.RawMessage(tc.value),
			Stored: json.RawMessage(mustJSON(t, malformedState(t, tc.typ, tc.body))),
		})
	}
	want := mustJSON(t, goldens) + "\n"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(path, []byte(want), 0o644))
	}
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.True(t, string(got) == want, "%s is out of date: if the change is meant, run with UPDATE_GOLDEN=1", path)
}

// Older versions never come back from a list whose nodes share an id, and no
// edit finds a node or a fragment under another key than its own.
func TestMalformedState_EverythingIsUnderItsOwnKey(t *testing.T) {
	var check func(name string, fs *FieldState)
	check = func(name string, fs *FieldState) {
		switch fs.Type {
		case TypeList:
			for key, node := range ListFromFieldState(fs).Nodes {
				assert.Equal(t, rgaNodeKey(node.ID), key, name)
			}
		case TypeText:
			for key, frags := range TextFromFieldState(fs).Frags {
				for _, f := range frags {
					assert.Equal(t, textOriginKey(f.Origin), key, name)
				}
			}
		case TypeDocument:
			for _, nested := range DocumentFromFieldState(fs).Fields {
				check(name, nested)
			}
		}
	}
	for _, tc := range malformedStates {
		check(tc.name, malformedState(t, tc.typ, tc.body))
	}
}

// Two servers may merge a repaired state a different number of times.
func TestMalformedState_MergingItWithItselfChangesNothing(t *testing.T) {
	for _, tc := range malformedStates {
		fs := malformedState(t, tc.typ, tc.body)
		merged, err := NewMergeEngine().MergeField(fs, malformedState(t, tc.typ, tc.body))
		require.NoError(t, err)
		assert.JSONEq(t, tc.value, mustJSON(t, heldValue(fs)), tc.name)
		assert.JSONEq(t, tc.value, mustJSON(t, heldValue(merged)), tc.name)
	}
}

// heldValue reads a state itself, not the value a peer sent along with it.
func heldValue(fs *FieldState) any {
	switch fs.Type {
	case TypeText:
		return TextFromFieldState(fs).Value()
	case TypeDocument:
		out := map[string]any{}
		for path, nested := range DocumentFromFieldState(fs).Fields {
			out[path] = heldValue(nested)
		}
		return out
	case TypeSet:
		return append([]json.RawMessage{}, SetFromFieldState(fs).Elements()...)
	case TypeList:
		return append([]json.RawMessage{}, ListFromFieldState(fs).Elements()...)
	default:
		return resolveFieldValue(fs)
	}
}

// A peer can give a field another type than the server's own model does.
func TestOwnWrite_AfterAPushOfAnotherType(t *testing.T) {
	values := map[CRDTType]any{TypeLWW: "v", TypeSet: []string{"v"}, TypeCounter: 7, TypeDocument: map[string]any{"v": 1}, TypeList: []string{"v"}, TypeText: "v"}
	for pushed, theirs := range values {
		for own, ours := range values {
			plugin := cyclePlugin()
			other := New(WithNodeID("other"))
			other.metadata = plugin.metadata
			write := func(p *Plugin, typ CRDTType, value any, at int64, node string) error {
				return p.writeFieldStates(t.Context(), "t", "1", map[string]CRDTType{"f": typ}, map[string]any{"f": value}, applyHLC(at, node))
			}
			require.NoError(t, write(other, pushed, theirs, 1, "other"))
			assert.NotPanics(t, func() {
				assert.NoError(t, write(plugin, own, ours, 2, "server"), "%s onto %s", own, pushed)
			}, "%s onto %s", own, pushed)

			// The record still works: this field, and the others beside it.
			state, err := plugin.metadata.ReadState(t.Context(), "t", "1")
			require.NoError(t, err, "%s onto %s", own, pushed)
			assert.Equal(t, own, state.Fields["f"].Type)
			require.NoError(t, write(plugin, own, ours, 3, "server"), "%s onto %s", own, pushed)
			good := orderChange(TypeLWW, 4, "a")
			good.Field, good.Value = "g", json.RawMessage(`1`)
			_, err = NewSyncController(plugin).HandlePush(t.Context(), &PushRequest{NodeID: "a", Changes: []ChangeRecord{good}})
			require.NoError(t, err, "%s onto %s", own, pushed)
		}
	}
}

// As json.Unmarshal does for any other type: null changes nothing, and
// anything else replaces what was there.
func TestStates_DecodeIntoAUsedValue(t *testing.T) {
	for _, tc := range []struct {
		state       json.Unmarshaler
		used, empty string
	}{
		{&ORSetState{}, `{"entries":{"1":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}]},"removed":{"k":true}}`, `{"entries":{},"removed":{}}`},
		{&PNCounterState{}, `{"inc":{"a":1},"dec":{"a":2}}`, `{"inc":{},"dec":{}}`},
		{&DocumentCRDTState{}, `{"fields":{"p":{"type":"lww","hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a","value":1}},"reset_hlc":{"ts":"1","c":0,"node":"a"},"deleted":{"q":{"ts":"1","c":0,"node":"a"}}}`, `{"fields":{}}`},
		{&RGAListState{}, `{"nodes":{"` + misplacedKey + `":` + misplacedNode(1, 0, `"x"`, "") + `}}`, `{"nodes":{}}`},
		{&TextState{}, `{"frags":{"` + misplacedKey + `":[` + misplacedFrag(1, 0, "abc") + `]}}`, `{"frags":{}}`},
	} {
		require.NoError(t, json.Unmarshal([]byte(tc.used), tc.state))
		before := mustJSON(t, tc.state)
		assert.NotEqual(t, tc.empty, before)
		require.NoError(t, json.Unmarshal([]byte(`null`), tc.state))
		assert.Equal(t, before, mustJSON(t, tc.state), "%T", tc.state)
		require.NoError(t, json.Unmarshal([]byte(`{}`), tc.state))
		assert.Equal(t, tc.empty, mustJSON(t, tc.state), "%T", tc.state)
		assert.Error(t, tc.state.UnmarshalJSON([]byte(`[]`)), "%T", tc.state)
	}
}

// Reading every level again for each level above it took a server a second for
// one push of this size.
func TestDocument_NestingCostsNoMoreThanItsSize(t *testing.T) {
	const levels, padding = 1000, 600
	pad := func(i int) string {
		return fmt.Sprintf(`"x%d":{"type":"lww","hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a","value":%q}`, i, strings.Repeat("v", padding))
	}
	deep, flat := `{"fields":{`+pad(0)+`}}`, make([]string, levels)
	for i := range levels {
		deep = `{"fields":{` + pad(i) + `,"p":{"type":"document","hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a","doc_state":` + deep + `}}}`
		flat[i] = pad(i)
	}
	fastest := func(body string) time.Duration {
		best := time.Hour
		for range 7 {
			start := time.Now()
			require.NoError(t, json.Unmarshal([]byte(body), &DocumentCRDTState{}))
			best = min(best, time.Since(start))
		}
		return best
	}
	assert.Less(t, fastest(deep), 15*fastest(`{"fields":{`+strings.Join(flat, ",")+`}}`))
}

// A background Syncer has nothing that recovers a panic. Each state arrives
// for a field that already holds a good one, so it has to be merged.
func TestSyncer_SurvivesMalformedStates(t *testing.T) {
	ctx := t.Context()
	for _, tc := range malformedStates {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"changes":[`+malformedStateChange(tc.typ, tc.body)+`],"latest_hlc":{"ts":"5","c":0,"node":"a"}}`)
			}))
			defer upstream.Close()

			plugin := cyclePlugin()
			own := map[string]any{"set": []string{"own"}, "counter": 7, "document": map[string]any{"own": 1}, "list": []string{"own"}, "text": "own"}[tc.typ]
			require.NoError(t, plugin.writeFieldStates(ctx, "t", "1", map[string]CRDTType{"f": CRDTType(tc.typ)}, map[string]any{"f": own}, applyHLC(3, "server")))
			_, err := NewSyncer(plugin, WithTransport(HTTPTransport(upstream.URL)), WithSyncTables("t")).Sync(ctx)
			require.NoError(t, err)

			state, err := plugin.metadata.ReadState(ctx, "t", "1")
			require.NoError(t, err)
			assert.Equal(t, int64(5), state.Fields["f"].HLC.Timestamp, "the pulled state was merged")
		})
	}
}

// Go code can still build a value that JSON cannot hold. Merging it is an
// error, not a missing field.
func TestMergeField_ReportsWhatCannotBeEncoded(t *testing.T) {
	set := func(key string) *FieldState {
		s := &ORSetState{Entries: map[string][]Tag{key: {{NodeID: "a", HLC: applyHLC(1, "a")}}}}
		return &FieldState{Type: TypeSet, HLC: applyHLC(1, "a"), SetState: s}
	}
	merged, err := NewMergeEngine().MergeField(set(`"a"`), set(`not json`))
	require.EqualError(t, err, "crdt: merged set cannot be encoded as JSON")
	assert.Nil(t, merged)
}

func TestMergeList_DoesNotShareNodesWithTheRemoteList(t *testing.T) {
	remote := NewRGAListState()
	require.NoError(t, remote.Insert("x", HLC{}, "a", applyHLC(1, "a")))
	merged := MergeList(NewRGAListState(), remote)
	merged.Delete(applyHLC(1, "a"))
	assert.Empty(t, merged.Elements())
	assert.Len(t, remote.Elements(), 1)
}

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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A text state that a peer pushed can hold a null fragment, or one that says
// it is longer than its content. Both used to panic, and nothing recovers a
// panic on a WebSocket or in a hub's sync loop.

// malformedText is testdata/text_malformed_golden.json, which crdt-js and
// crdt-dart read to prove that they show the same text.
type malformedText struct {
	Name    string            `json:"name"`
	State   json.RawMessage   `json:"state"`
	Value   string            `json:"value"`
	Length  int               `json:"length"`
	Delta   []TextDelta       `json:"delta"`
	Scripts []malformedScript `json:"scripts"`
	// Compacted is the value once everything deleted is compacted.
	Compacted string `json:"compacted"`
	// Merged is the value of State merged with the state of the case before.
	Merged string `json:"merged"`
}

// malformedScript is edits applied one after the other, each to the result of
// the last. FromMerge starts from State merged into an empty text.
type malformedScript struct {
	FromMerge bool            `json:"from_merge"`
	Edits     []malformedEdit `json:"edits"`
	Delta     []TextDelta     `json:"delta"`
}

func (c *malformedText) script(t testing.TB, fromMerge bool, from int64, ops []TextOp) malformedScript {
	s := reloadText(t, c.State)
	if fromMerge {
		s = MergeText(NewTextState(), s)
	}
	out := malformedScript{FromMerge: fromMerge}
	for k, op := range ops {
		var at HLC
		if from > 0 {
			at = applyHLC(from+int64(k), "c")
		}
		require.NoError(t, s.Apply(&op, at.NodeID, at))
		out.Edits = append(out.Edits, malformedEdit{Op: op, HLC: at, Value: s.Value(), Length: s.Len()})
	}
	out.Delta = append([]TextDelta{}, s.Delta()...)
	return out
}

type malformedEdit struct {
	Op     TextOp `json:"op"`
	HLC    HLC    `json:"hlc"`
	Value  string `json:"value"`
	Length int    `json:"length"`
}

func textFrag(origin HLC, start int, content string, length int, parent TextRef) *TextFragment {
	return &TextFragment{Origin: origin, Start: start, Content: content, Length: length, Parent: parent}
}

func textFrags(t testing.TB, frags map[string][]*TextFragment) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"frags": frags})
	require.NoError(t, err)
	return raw
}

func malformedTexts(t testing.TB) []malformedText {
	a, b := applyHLC(1, "a"), applyHLC(2, "b")
	ka, kb := textOriginKey(a), textOriginKey(b)
	top := TextRef{}
	abc := func() *TextFragment { return textFrag(a, 0, "abc", 3, top) }
	type frags = map[string][]*TextFragment
	dead := func(f *TextFragment) *TextFragment { f.Tombstone = true; return f }

	var sameStarts []*TextFragment
	for i := 0; i < 40; i++ {
		sameStarts = append(sameStarts, textFrag(a, i%3*20, string(rune('A'+i)), 1, top))
	}

	cases := []malformedText{
		{Name: "no frags map", State: json.RawMessage(`{}`)},
		{Name: "null frags map", State: json.RawMessage(`{"frags":null}`)},
		{Name: "null origin", State: textFrags(t, frags{ka: nil, kb: {textFrag(b, 0, "b", 1, top)}})},
		{Name: "only a null fragment", State: textFrags(t, frags{ka: {nil}})},
		{Name: "null before a fragment", State: textFrags(t, frags{ka: {nil, abc()}})},
		{Name: "null after a fragment", State: textFrags(t, frags{ka: {abc(), nil}})},
		{Name: "null between fragments", State: textFrags(t, frags{ka: {abc(), nil, textFrag(a, 3, "def", 3, top)}})},
		{Name: "longer than its content", State: textFrags(t, frags{ka: {textFrag(a, 0, "ab", 10, top)}})},
		{Name: "longer than its astral content", State: textFrags(t, frags{ka: {textFrag(a, 0, "\U0001F600b", 10, top)}})},
		{Name: "shorter than its content", State: textFrags(t, frags{ka: {textFrag(a, 0, "abcdef", 2, top)}})},
		{Name: "negative length", State: textFrags(t, frags{ka: {textFrag(a, 0, "abc", -4, top)}})},
		{Name: "content, minus one long", State: textFrags(t, frags{ka: {textFrag(a, 0, "abc", -1, top)}})},
		{Name: "nothing, three long", State: textFrags(t, frags{ka: {textFrag(a, 0, "", 3, top)}})},
		{Name: "many fragments that share a start", State: textFrags(t, frags{ka: sameStarts})},
		{Name: "negative start", State: textFrags(t, frags{ka: {textFrag(a, -2, "abcd", 4, top)}})},
		{Name: "no length", State: textFrags(t, frags{ka: {textFrag(a, 0, "abc", 0, top)}})},
		{Name: "overlapping fragments", State: textFrags(t, frags{ka: {abc(), textFrag(a, 1, "xyz", 3, top)}})},
		{Name: "fragments out of order", State: textFrags(t, frags{ka: {textFrag(a, 3, "def", 3, top), abc()}})},
		{Name: "deleted and too long", State: textFrags(t, frags{ka: {dead(textFrag(a, 0, "ab", 10, top)), dead(textFrag(a, 10, "", 5, top))}})},
		{Name: "zero origin", State: textFrags(t, frags{textOriginKey(HLC{}): {textFrag(HLC{}, 0, "zero", 4, top)}, ka: {abc()}})},
		{Name: "origin that follows itself", State: textFrags(t, frags{ka: {textFrag(a, 0, "abc", 3, TextRef{Origin: a, Offset: 1})}})},
		{Name: "origins that follow each other", State: textFrags(t, frags{
			ka: {textFrag(a, 0, "abc", 3, TextRef{Origin: b})}, kb: {textFrag(b, 0, "xyz", 3, TextRef{Origin: a})},
		})},
		{Name: "origin under another key", State: textFrags(t, frags{"other": {abc()}, kb: {textFrag(b, 0, "b", 1, TextRef{Origin: a})}})},
		{Name: "one origin under two keys", State: textFrags(t, frags{ka: {abc()}, "other": {textFrag(a, 0, "xyz", 3, top)}})},
		{Name: "follows a character before the start", State: textFrags(t, frags{
			ka: {abc()}, kb: {textFrag(b, 0, "b", 1, TextRef{Origin: a, Offset: -3})},
		})},
		{Name: "siblings after a character that is not there", State: textFrags(t, frags{
			ka: {abc()}, kb: {textFrag(b, 0, "b", 1, TextRef{Origin: a, Offset: 9})},
			textOriginKey(applyHLC(3, "a")): {textFrag(applyHLC(3, "a"), 0, "c", 1, TextRef{Origin: a, Offset: 9})},
		})},
		{Name: "one origin with two parents", State: textFrags(t, frags{
			ka: {textFrag(a, 0, "abc", 3, TextRef{Origin: b})}, kb: {textFrag(b, 0, "xyz", 3, top)},
		})},
		{Name: "keys that JavaScript objects inherit", State: textFrags(t, frags{"constructor": {abc()}, "__proto__": {abc(), nil}, ka: {abc()}})},
	}

	r := rand.New(rand.NewSource(11))
	origins := []HLC{a, b, applyHLC(3, "a"), applyHLC(4, "b"), {}}
	for i := 0; i < 40; i++ {
		fs := frags{}
		for _, origin := range origins[:2+r.Intn(4)] {
			start := 0
			var list []*TextFragment
			for k := 1 + r.Intn(4); k > 0; k-- {
				if r.Intn(6) == 0 {
					list = append(list, nil)
					continue
				}
				content := []string{"", "p", "qr", "stu", "\U0001F600v"}[r.Intn(5)]
				length := len([]rune(content))
				if r.Intn(3) == 0 {
					length = r.Intn(9) - 2
				}
				f := textFrag(origin, start, content, length, TextRef{Origin: origins[r.Intn(len(origins))], Offset: r.Intn(6) - 1})
				f.Tombstone = r.Intn(4) == 0
				if r.Intn(4) == 0 {
					f.Attrs = map[string]AttrState{"bold": {Value: json.RawMessage(`true`), HLC: origin, NodeID: "a"}}
				}
				list = append(list, f)
				start += length + r.Intn(5)/4
			}
			fs[textOriginKey(origin)] = list
		}
		cases = append(cases, malformedText{Name: fmt.Sprintf("random %d", i), State: textFrags(t, fs)})
	}

	for i := range cases {
		c := &cases[i]
		load := func() *TextState { return reloadText(t, c.State) }
		c.Value, c.Length = load().Value(), load().Len()
		c.Delta = append([]TextDelta{}, load().Delta()...)
		compacted := load()
		compacted.Compact(applyHLC(100, "z"))
		c.Compacted = compacted.Value()
		c.Merged = MergeText(load(), reloadText(t, cases[max(i-1, 0)].State)).Value()

		type ops = []TextOp
		insert := func(ref TextRef, origin HLC, content string) TextOp {
			return TextOp{Op: TextOpInsert, Ref: ref, Origin: origin, Content: content}
		}
		inherited := map[string]json.RawMessage{}
		for _, name := range []string{"constructor", "toString", "__proto__", "bold"} {
			inherited[name] = json.RawMessage(`{"on":true}`)
		}
		c.Scripts = append(c.Scripts,
			c.script(t, false, 20, ops{
				{Op: TextOpDelete, Spans: []TextSpan{{Origin: a, Start: 1, Length: 1}}},
				{Op: TextOpFormat, Spans: []TextSpan{{Origin: a, Start: 5, Length: 2}, {Origin: b, Start: -1, Length: 2}},
					Attrs: map[string]json.RawMessage{"bold": json.RawMessage(`true`)}},
				{Op: TextOpDelete, Spans: []TextSpan{{Origin: a, Start: 7, Length: -3}, {Origin: HLC{}, Start: 0, Length: 2}}},
				insert(TextRef{Origin: a, Offset: 2}, a, "+"),
				insert(TextRef{Origin: a, Offset: 6}, applyHLC(24, "c"), "new"),
			}),
			c.script(t, false, 20, ops{
				{Op: TextOpDelete, Spans: []TextSpan{{Origin: a, Start: 0, Length: 1}}},
				insert(TextRef{Origin: a, Offset: 1}, a, "+"),
				{Op: TextOpFormat, Spans: []TextSpan{{Origin: a, Start: 0, Length: 2}}, Attrs: inherited},
				{Op: TextOpInsert, Ref: TextRef{Origin: a, Offset: 1}, Content: "f", Attrs: inherited},
				{Op: TextOpFormat, Spans: []TextSpan{{Origin: a, Start: 0, Length: 9}}, Attrs: map[string]json.RawMessage{"toString": json.RawMessage(`null`)}},
			}),
			c.script(t, true, 20, ops{insert(TextRef{Origin: a, Offset: 1}, a, "+")}),
			c.script(t, false, 0, ops{insert(top, HLC{}, "no clock"), insert(TextRef{Offset: 4}, HLC{}, "nor here")}),
			c.script(t, false, 20, ops{insert(TextRef{Origin: a, Offset: -1}, a, "x"), insert(top, applyHLC(1, "A"), "older")}),
		)
	}
	return cases
}

// reloadText reads a text back the way a push, a pull or the shadow table does.
func reloadText(t testing.TB, raw json.RawMessage) *TextState {
	t.Helper()
	var out TextState
	require.NoError(t, json.Unmarshal(raw, &out))
	return &out
}

func TestTextMalformed_GoldenFixture(t *testing.T) {
	const path = "testdata/text_malformed_golden.json"
	lines := make([]string, 0, 64)
	for _, c := range malformedTexts(t) {
		lines = append(lines, mustJSON(t, c))
	}
	got := "[\n" + strings.Join(lines, ",\n") + "\n]\n"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(path, []byte(got), 0o600))
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, string(want), got, "run with UPDATE_GOLDEN=1 if the change is meant")
}

// A state can come from Go code or from another codec, and then no
// UnmarshalJSON has dropped its nulls. Nor has it moved a fragment to its own
// key, so here one under another key is not shown.
func TestTextMalformed_WithoutJSON(t *testing.T) {
	texts := malformedTexts(t)
	load := func(raw json.RawMessage) *TextState {
		var s struct{ Frags map[string][]*TextFragment }
		require.NoError(t, json.Unmarshal(raw, &s))
		return &TextState{Frags: s.Frags}
	}
	misplaced := map[string]string{"origin under another key": "b"}
	for i, c := range texts {
		t.Run(c.Name, func(t *testing.T) {
			if want, ok := misplaced[c.Name]; ok {
				assert.Equal(t, want, load(c.State).Value())
				return
			}
			assert.Equal(t, c.Value, load(c.State).Value())
			assert.Equal(t, c.Delta, append([]TextDelta{}, load(c.State).Delta()...))
			compacted := load(c.State)
			compacted.Compact(applyHLC(100, "z"))
			assert.Equal(t, c.Compacted, compacted.Value())

			in, previous := load(c.State), load(texts[max(i-1, 0)].State)
			before := mustJSON(t, in)
			assert.Equal(t, c.Merged, MergeText(in, previous).Value())
			assert.Equal(t, before, mustJSON(t, in), "merging changes neither side")

			for _, script := range c.Scripts {
				s := load(c.State)
				if script.FromMerge {
					s = MergeText(s, NewTextState())
				}
				for _, edit := range script.Edits {
					require.NoError(t, s.Apply(&edit.Op, edit.HLC.NodeID, edit.HLC))
					assert.Equal(t, edit.Value, s.Value())
				}
			}
			_, err := load(c.State).Insert(TextRef{Origin: applyHLC(1, "a"), Offset: 2}, "+", "a", applyHLC(30, "a"))
			require.NoError(t, err)
		})
	}
}

func TestMergeText_ResultSharesNoAttributes(t *testing.T) {
	a := applyHLC(1, "a")
	bold := func(content string) *TextState {
		f := textFrag(a, 0, content, len(content), TextRef{})
		f.Attrs = map[string]AttrState{"bold": {Value: json.RawMessage(`true`), HLC: a, NodeID: "a"}}
		return &TextState{Frags: map[string][]*TextFragment{textOriginKey(a): {f}}}
	}
	short, long := bold("abcd"), bold("abcdef")
	before := mustJSON(t, long)
	at := applyHLC(9, "b")
	require.NoError(t, MergeText(short, long).Apply(&TextOp{
		Op: TextOpFormat, Spans: []TextSpan{{Origin: a, Start: 4, Length: 2}},
		Attrs: map[string]json.RawMessage{"bold": json.RawMessage(`null`)},
	}, "b", at))
	assert.Equal(t, before, mustJSON(t, long))
}

// Merging used to compare every fragment with every boundary, and to split
// the whole content again for every piece.
func TestMergeText_ManyFragments(t *testing.T) {
	const n = 6000
	a := applyHLC(1, "a")
	overlapping := func(offset int) *TextState {
		s := NewTextState()
		for i := 0; i < n; i++ {
			s.Frags[textOriginKey(a)] = append(s.Frags[textOriginKey(a)], textFrag(a, i*2+offset, "", 1<<40, TextRef{}))
		}
		return s
	}
	whole, cut := NewTextState(), NewTextState()
	whole.Frags[textOriginKey(a)] = []*TextFragment{textFrag(a, 0, strings.Repeat("x", 20*n), 20*n, TextRef{})}
	for i := 0; i < n; i++ {
		cut.Frags[textOriginKey(a)] = append(cut.Frags[textOriginKey(a)], textFrag(a, 20*i, strings.Repeat("x", 20), 20, TextRef{}))
	}
	done := make(chan int, 2)
	go func() {
		done <- len(MergeText(overlapping(0), overlapping(1)).Frags[textOriginKey(a)])
		done <- len(MergeText(whole, cut).Value())
	}()
	for _, want := range []int{4*n - 1, 20 * n} {
		select {
		case got := <-done:
			assert.Equal(t, want, got)
		case <-time.After(5 * time.Second):
			t.Fatal("the merge did not finish")
		}
	}
}

func TestTextMalformed_WhatIsShown(t *testing.T) {
	want := map[string]string{
		"no frags map":                         "",
		"null origin":                          "b",
		"only a null fragment":                 "",
		"null before a fragment":               "abc",
		"null after a fragment":                "abc",
		"null between fragments":               "abcdef",
		"longer than its content":              "ab",
		"longer than its astral content":       "\U0001F600b",
		"origins that follow each other":       "xabcyz",
		"origin that follows itself":           "abc",
		"keys that JavaScript objects inherit": "abc",
	}
	seen := 0
	for _, c := range malformedTexts(t) {
		if value, ok := want[c.Name]; ok {
			assert.Equal(t, value, c.Value, c.Name)
			seen++
		}
	}
	assert.Len(t, want, seen)
}

func TestTextMalformed_EveryOperationReturns(t *testing.T) {
	ctx := context.Background()
	for _, c := range malformedTexts(t) {
		t.Run(c.Name, func(t *testing.T) {
			load := func() *TextState { return reloadText(t, c.State) }
			for i := -1; i <= load().Len(); i++ {
				if ref, ok := load().RefAt(i); ok {
					_, found := load().IndexOf(ref)
					assert.True(t, found)
					_, err := load().Delete(ref, 1)
					_ = err // a state this odd may have no such character
				}
				if pos, ok := load().PositionAt(i, TextBefore); ok {
					load().ResolvePosition(pos)
				}
			}
			for _, s := range []string{"", "abX", "hello"} {
				_, err := load().SetString(s, "c", applyHLC(30, "c"))
				_ = err
			}

			// Two devices' rows for one field, which a read merges.
			_, store := cycleServer()
			for i, device := range []string{"a", "b"} {
				require.NoError(t, store.WriteFieldState(ctx, "t", "1", "f",
					&FieldState{Type: TypeText, HLC: applyHLC(int64(50+i), device), NodeID: device, TextState: load()}))
			}
			state, err := store.ReadState(ctx, "t", "1")
			require.NoError(t, err)
			assert.Equal(t, MergeText(load(), load()).Value(), state.Fields["f"].TextState.Value())
			assert.NotEmpty(t, InspectState(state).String())
		})
	}
}

func textStateChange(ts int64, state string) string {
	return fmt.Sprintf(`{"table":"t","pk":"1","field":"f","crdt_type":"text","hlc":{"ts":"%[1]d","c":0,"node":"a"},"node_id":"a",`+
		`"state":{"type":"text","hlc":{"ts":"%[1]d","c":0,"node":"a"},"node_id":"a","text_state":%[2]s}}`, ts, state)
}

func textOpChange(ts int64, op string) string {
	return fmt.Sprintf(`{"table":"t","pk":"1","field":"f","crdt_type":"text","hlc":{"ts":"%[1]d","c":0,"node":"a"},"node_id":"a","text_op":%[2]s}`, ts, op)
}

// The reported crash: over a WebSocket nothing recovers a panic, so these
// pushes ended the process.
func TestWebSocket_SurvivesMalformedText(t *testing.T) {
	origin := `{"ts":"1","c":0,"node":"a"}`
	key := textOriginKey(applyHLC(1, "a"))
	frag := fmt.Sprintf(`{"origin":%s,"start":0,"content":"ab","length":10}`, origin)
	for name, changes := range map[string][]string{
		"null fragment": {
			textStateChange(5, `{"frags":{"x":[null]}}`), textStateChange(6, `{"frags":{"x":[null]}}`),
		},
		"no frags map, then an insert": {
			textStateChange(5, `{}`), textOpChange(6, `{"op":"insert","content":"hi"}`),
		},
		"no text state": {
			textStateChange(5, `null`), textStateChange(6, `null`), textOpChange(7, `{"op":"insert","content":"hi"}`),
		},
		"a delete past the content": {
			textStateChange(5, fmt.Sprintf(`{"frags":{%q:[%s]}}`, key, frag)),
			textOpChange(6, fmt.Sprintf(`{"op":"delete","spans":[{"origin":%s,"start":5,"length":1}]}`, origin)),
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctrl, store := cycleServer()
			conn := &cycleConn{}
			for i, change := range changes {
				conn.in = append(conn.in, fmt.Sprintf(`{"type":%q,"request_id":"r%d","payload":{"node_id":"a","changes":[%s]}}`, WSPushRequest, i, change))
			}
			_ = NewWebSocketHandler(ctrl, conn, nil).Serve(context.Background())

			require.Len(t, conn.out, len(changes))
			for _, answer := range conn.out {
				assert.Contains(t, answer, `"merged":1`)
			}
			pulled, err := ctrl.HandlePull(context.Background(), &PullRequest{Tables: []string{"t"}})
			require.NoError(t, err)
			assert.NotContains(t, mustJSON(t, pulled), "[null", "no peer is sent a null fragment")
			_, err = store.ReadState(context.Background(), "t", "1")
			require.NoError(t, err)
		})
	}
}

// A hub pulls whatever its upstream holds, in a goroutine that nothing
// recovers either.
func TestSyncer_SurvivesNullTextFragments(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"changes":[`+textStateChange(6, `{"frags":{"x":[null]}}`)+`],"latest_hlc":{"ts":"6","c":0,"node":"a"}}`)
	}))
	defer upstream.Close()

	ctx := context.Background()
	plugin := cyclePlugin()
	kept := NewTextState()
	_, err := kept.Insert(TextRef{}, "kept", "a", applyHLC(1, "a"))
	require.NoError(t, err)
	require.NoError(t, plugin.metadata.WriteFieldState(ctx, "t", "1", "f", kept.ToFieldState(applyHLC(1, "a"), "a")))
	_, err = NewSyncer(plugin, WithTransport(HTTPTransport(upstream.URL)), WithSyncTables("t")).Sync(ctx)
	require.NoError(t, err)

	state, err := plugin.metadata.ReadState(ctx, "t", "1")
	require.NoError(t, err)
	assert.Equal(t, "kept", state.Fields["f"].TextState.Value())
	assert.Equal(t, int64(6), state.Fields["f"].HLC.Timestamp, "the pulled state was merged")
}

func TestTextState_Unmarshal(t *testing.T) {
	var s TextState
	require.Error(t, json.Unmarshal([]byte(`{"frags":[]}`), &s))

	// Nothing of what was there stays, the cached walk included.
	for i, value := range []string{"first", "second"} {
		src := NewTextState()
		_, err := src.Insert(TextRef{}, value, "a", applyHLC(int64(i+1), "a"))
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal([]byte(mustJSON(t, src)), &s))
		assert.Equal(t, value, s.Value())
	}
	require.NoError(t, json.Unmarshal([]byte(`{"frags":{"x":[null],"y":null,"z":[]}}`), &s))
	assert.Equal(t, `{"frags":{}}`, mustJSON(t, &s))
}

// Two people typing in turn make a chain, each insert after the one before.
// The walk used to look at every insert for every insert: this chain took over
// a minute.
func TestTextWalk_LongChain(t *testing.T) {
	const n = 60000
	s := NewTextState()
	ref := TextRef{}
	for i := 0; i < n; i++ {
		at := applyHLC(int64(i+1), []string{"a", "b"}[i%2])
		s.Frags[textOriginKey(at)] = []*TextFragment{textFrag(at, 0, string(rune('a'+i%26)), 1, ref)}
		ref = TextRef{Origin: at}
	}
	done := make(chan string, 1)
	go func() { done <- s.Value() }()
	select {
	case value := <-done:
		assert.Len(t, value, n)
		assert.True(t, strings.HasPrefix(value, "abcdefghijklmnopqrstuvwxyzab"))
	case <-time.After(20 * time.Second):
		t.Fatal("reading the text did not finish")
	}
}

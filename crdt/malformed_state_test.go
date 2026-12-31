package crdt

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/xraph/grove/hook"
)

// A set, counter or document state as a peer can send it: with parts missing
// or null. Servers up to v1.10.6 store it and send it on as it is.
var malformedStates = []struct {
	name, typ, body string
	value           string // what every client shows
}{
	{"set empty", "set", `"set_state":{}`, `[]`},
	{"set null maps", "set", `"set_state":{"entries":null,"removed":null}`, `[]`},
	{"set null tags", "set", `"set_state":{"entries":{"\"a\"":null,"\"b\"":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}]}}`, `["b"]`},
	{"set null removed", "set", `"set_state":{"entries":{"\"b\"":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}]},"removed":null}`, `["b"]`},
	{"set null tags only", "set", `"set_state":{"entries":{"\"a\"":null},"removed":{}}`, `[]`},
	{"counter empty", "counter", `"counter_state":{}`, `0`},
	{"counter null inc", "counter", `"counter_state":{"inc":null,"dec":{"a":2}}`, `-2`},
	{"counter null dec", "counter", `"counter_state":{"inc":{"a":2},"dec":null}`, `2`},
	{"document empty", "document", `"doc_state":{}`, `{}`},
	{"document null fields", "document", `"doc_state":{"fields":null}`, `{}`},
	{"document null field", "document", `"doc_state":{"fields":{"gone":null,"p":{"type":"lww","hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a","value":1}}}`, `{"p":1}`},
	{"document with a set", "document", nestedMalformed("set", `"set_state":{}`), `{"p":[]}`},
	{"document with a counter", "document", nestedMalformed("counter", `"counter_state":{}`), `{"p":0}`},
	{"document in a document", "document", nestedMalformed("document", `"doc_state":{"fields":{"q":null}}`), `{"p":{}}`},
}

func nestedMalformed(typ, body string) string {
	return fmt.Sprintf(`"doc_state":{"fields":{"p":{"type":%q,"hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a",%s}}}`, typ, body)
}

func malformedStateChange(ts int, typ, body string) string {
	return fmt.Sprintf(`{"table":"t","pk":"1","field":"f","crdt_type":%q,"hlc":{"ts":"%d","c":0,"node":"a"},"node_id":"a",`+
		`"state":{"type":%q,"hlc":{"ts":"%d","c":0,"node":"a"},"node_id":"a",%s}}`, typ, ts, typ, ts, body)
}

func malformedState(t *testing.T, typ, body string) *FieldState {
	t.Helper()
	var c ChangeRecord
	require.NoError(t, json.Unmarshal([]byte(malformedStateChange(5, typ, body)), &c))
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
			require.NoError(t, json.Unmarshal([]byte(malformedStateChange(5, tc.typ, tc.body)), &c))
			c.Table = "notes"
			_, err := NewSyncController(p).HandlePush(t.Context(), &PushRequest{Changes: []ChangeRecord{c}, NodeID: "a"})
			require.NoError(t, err)

			own := map[string]any{"set": []string{"x"}, "counter": 7, "document": map[string]any{"x": 1}}[tc.typ]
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
			Change: json.RawMessage(malformedStateChange(5, tc.typ, tc.body)),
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

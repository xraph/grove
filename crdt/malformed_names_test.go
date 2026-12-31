package crdt

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// malformedNameGolden is one field of testdata/malformed_names_golden.json:
// a damaged state stored under a name that every JavaScript object has, and a
// normal edit after it. crdt-js and crdt-dart replay it and must show Value.
type malformedNameGolden struct {
	Name string `json:"name"`
	// Changes are raw, because decoding one already drops what is damaged.
	Changes []json.RawMessage `json:"changes"`
	Value   json.RawMessage   `json:"value"`
}

func malformedNameChanges(name string) map[string][]string {
	const (
		id   = `{"ts":"1","c":0,"node":"a"}`
		head = `{"ts":"0","c":0,"node":""}`
		key  = `HLC{ts:1 c:0 node:a}`
	)
	field, err := json.Marshal(name)
	if err != nil {
		panic(err)
	}
	change := func(ts int, typ, rest string) string {
		return fmt.Sprintf(`{"table":"t","pk":"1","field":%s,"crdt_type":%q,"hlc":{"ts":"%d","c":0,"node":"a"},"node_id":"a",%s}`, field, typ, ts, rest)
	}
	state := func(typ, body string) string {
		return fmt.Sprintf(`"state":{"type":%q,"hlc":{"ts":"5","c":0,"node":"a"},"node_id":"a",%s}`, typ, body)
	}
	// Next to one good node: a null, the zero id, no id, and a node that
	// follows itself, one of them under the name.
	list := func(bad string) string {
		return fmt.Sprintf(`"list_state":{"nodes":{%q:{"id":%s,"node_id":"a","parent_id":%s,"value":"kept"},%s:%s}}`, key, id, head, field, bad)
	}
	text := fmt.Sprintf(`"text_state":{"frags":{%q:[null,{"origin":%s,"start":0,"content":"kept","length":9}],%s:[null]}}`, key, id, field)
	insert := change(6, "list", fmt.Sprintf(`"list_op":{"op":"insert","parent_id":%s,"value":"new"}`, id))

	out := map[string][]string{
		"text": {change(5, "text", state("text", text)), change(6, "text", `"text_op":{"op":"insert","content":"new "}`)},
	}
	for label, bad := range map[string]string{
		"null":    `null`,
		"no_id":   `{"value":"lost"}`,
		"zero_id": fmt.Sprintf(`{"id":%s,"node_id":"a","parent_id":%s,"value":"lost"}`, head, head),
		"itself":  `{"id":{"ts":"3","c":0,"node":"a"},"node_id":"a","parent_id":{"ts":"3","c":0,"node":"a"},"value":"lost"}`,
	} {
		out["list_"+label] = []string{change(5, "list", state("list", list(bad))), insert}
		nested := fmt.Sprintf(`"doc_state":{"fields":{%s:{"type":"list","hlc":%s,"node_id":"a",%s}}}`, field, id, list(bad))
		out["document_"+label] = []string{
			change(5, "document", state("document", nested)),
			change(6, "document", `"value":{"path":"other","value":1}`),
		}
	}
	return out
}

func malformedNameValue(t *testing.T, changes []string) json.RawMessage {
	t.Helper()
	var fs *FieldState
	for _, raw := range changes {
		var c ChangeRecord
		require.NoError(t, json.Unmarshal([]byte(raw), &c))
		next, err := ApplyChange(nil, fs, &c)
		require.NoError(t, err)
		fs = next
	}
	switch fs.Type {
	case TypeList:
		return json.RawMessage(mustJSON(t, fs.ListState.Elements()))
	case TypeDocument:
		return json.RawMessage(mustJSON(t, fs.DocState.Resolve()))
	default:
		return json.RawMessage(mustJSON(t, fs.TextState.Value()))
	}
}

func TestMalformedNames_GoldenFixture(t *testing.T) {
	const path = "testdata/malformed_names_golden.json"
	var goldens []malformedNameGolden
	for _, name := range inheritedNames {
		changes := malformedNameChanges(name)
		for _, label := range slices.Sorted(maps.Keys(changes)) {
			g := malformedNameGolden{Name: label + " " + name, Value: malformedNameValue(t, changes[label])}
			for _, c := range changes[label] {
				g.Changes = append(g.Changes, json.RawMessage(c))
			}
			goldens = append(goldens, g)
		}
	}
	want := mustJSON(t, goldens) + "\n"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(path, []byte(want), 0o644))
	}
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.True(t, string(got) == want, "%s is out of date: if the change is meant, run with UPDATE_GOLDEN=1", path)
}

// What the damage hides must be gone, and what was good must still be there.
func TestMalformedNames_WhatIsShown(t *testing.T) {
	for _, name := range append([]string{"plainname"}, inheritedNames...) {
		for label, changes := range malformedNameChanges(name) {
			want := `["kept","new"]`
			switch {
			case label == "text":
				want = `"new kept"`
			case label[:3] == "doc":
				want = fmt.Sprintf(`{%q:["kept"],"other":1}`, name)
			}
			assert.JSONEq(t, want, string(malformedNameValue(t, changes)), "%s as %s", name, label)
		}
	}
}

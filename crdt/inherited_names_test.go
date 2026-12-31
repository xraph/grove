package crdt

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A peer picks the names in a change: the table, the key, the field, the node
// and the path in a document. Every JavaScript object already has members with
// some of those names, so crdt-js is the client that can mix them up.
var inheritedNames = []string{"constructor", "__proto__", "toString", "hasOwnProperty"}

// nameGolden is one record of testdata/inherited_names_golden.json, which
// crdt-js and crdt-dart replay to prove they reach Go's result.
type nameGolden struct {
	Name    string         `json:"name"`
	Changes []ChangeRecord `json:"changes"`
	// States and Values are the CRDT state and the visible value per field.
	States map[string]json.RawMessage `json:"states"`
	Values map[string]json.RawMessage `json:"values"`
}

// nameHistories returns one history per place a peer's name can be, with name
// in that place.
func nameHistories(name string) map[string][]ChangeRecord {
	as := func(c ChangeRecord, edit func(*ChangeRecord)) ChangeRecord {
		edit(&c)
		return c
	}
	lww := func(ts int64, node, value string) ChangeRecord {
		return as(orderChange(TypeLWW, ts, node), func(c *ChangeRecord) { c.Value = json.RawMessage(value) })
	}
	count := func(ts int64, node string, inc, dec int64) ChangeRecord {
		return as(orderChange(TypeCounter, ts, node), func(c *ChangeRecord) {
			c.CounterDelta = &CounterDelta{Increment: inc, Decrement: dec}
		})
	}
	set := func(ts int64, node string, op SetOp, elements string) ChangeRecord {
		return as(orderChange(TypeSet, ts, node), func(c *ChangeRecord) {
			c.SetOp = &SetOperation{Op: op, Elements: json.RawMessage(elements)}
			if op == SetOpRemove {
				c.SetOp.Tags = []Tag{{NodeID: "a", HLC: applyHLC(1, "a")}}
			}
		})
	}
	text := func(ts int64, node, content string) ChangeRecord {
		return as(orderChange(TypeText, ts, node), func(c *ChangeRecord) {
			c.TextOp = &TextOp{Op: TextOpInsert, Origin: c.HLC, Content: content}
		})
	}
	insert := func(ts int64, node, value string) ChangeRecord {
		return orderList(ts, node, ListOp{Op: ListOpInsert, NodeID: applyHLC(ts, node), Value: json.RawMessage(value)})
	}
	inField := func(changes ...ChangeRecord) []ChangeRecord {
		for i := range changes {
			changes[i].Field = name
		}
		return changes
	}

	return map[string][]ChangeRecord{
		"field_lww":             inField(lww(1, "a", `1`), lww(3, "b", `{"x":3}`), lww(2, "c", `2`)),
		"field_counter":         inField(count(1, "a", 1, 0), count(2, "b", 5, 2), count(3, "a", 4, 0)),
		"field_set":             inField(set(1, "a", SetOpAdd, `["x","y"]`), set(2, "b", SetOpRemove, `["x"]`)),
		"field_list":            inField(insert(1, "a", `"x"`), insert(2, "b", `"y"`)),
		"field_document":        inField(orderDocSet(1, "a", "p", `1`), orderDocSet(2, "b", "q", `2`)),
		"field_text":            inField(text(1, "a", "one"), text(2, "b", "two")),
		"field_next_to_another": append(inField(lww(1, "a", `1`)), lww(2, "a", `2`)),
		"table_and_key": {
			as(lww(1, "a", `1`), func(c *ChangeRecord) { c.Table, c.PK = name, name }),
			as(lww(2, "b", `2`), func(c *ChangeRecord) { c.Table, c.PK = name, name }),
		},
		"counter_node": {count(1, name, 5, 1), count(2, "b", 1, 0), count(3, name, 7, 2), count(1, name, 5, 1)},
		"set_node":     {set(1, name, SetOpAdd, `["x"]`), set(2, "b", SetOpAdd, `["y"]`)},
		"list_node":    {insert(1, name, `"x"`), insert(2, "b", `"y"`)},
		"text_node":    {text(1, name, "one"), text(2, "b", "two")},
		"set_element": {
			set(1, "a", SetOpAdd, fmt.Sprintf(`[%q,"x",{%q:1}]`, name, name)),
			set(2, "b", SetOpRemove, `["x"]`),
		},
		"document_path":       {orderDocSet(1, "a", name, `1`), orderDocSet(3, "b", name, `{"x":3}`), orderDocSet(2, "c", name, `2`)},
		"document_path_gone":  {orderDocSet(1, "a", name, `1`), orderDocSet(1, "a", "p", `1`), orderDocDelete(3, "b", name), orderDocSet(2, "c", name, `2`)},
		"document_path_under": {orderDocSet(1, "a", "p."+name, `1`), orderDocDelete(3, "b", "p"), orderDocSet(4, "c", "p."+name, `4`)},
	}
}

func nameGoldenOf(t *testing.T, label string, changes []ChangeRecord) nameGolden {
	t.Helper()
	fields := map[string]*FieldState{}
	for i := range changes {
		next, err := ApplyChange(nil, fields[changes[i].Field], &changes[i])
		require.NoError(t, err)
		fields[changes[i].Field] = next
	}
	g := nameGolden{
		Name: label, Changes: changes,
		States: map[string]json.RawMessage{}, Values: map[string]json.RawMessage{},
	}
	for field, fs := range fields {
		value := fs.Value
		var state any = fs.Value
		switch fs.Type {
		case TypeCounter:
			state = fs.CounterState
			value = json.RawMessage(mustJSON(t, fs.CounterState.Value()))
		case TypeSet:
			state = fs.SetState
		case TypeList:
			state = fs.ListState
		case TypeDocument:
			state = fs.DocState
		case TypeText:
			state = fs.TextState
			value = json.RawMessage(mustJSON(t, fs.TextState.Value()))
		}
		g.States[field] = json.RawMessage(mustJSON(t, state))
		g.Values[field] = value
	}
	return g
}

// A name that means something to a JavaScript object is a name like any other.
func TestInheritedNames_LikeAnyOther(t *testing.T) {
	const plain = "plainname"
	for _, name := range inheritedNames {
		ordinary := nameHistories(plain)
		for place, changes := range nameHistories(name) {
			got := nameGoldenOf(t, place, changes)
			want := strings.ReplaceAll(mustJSON(t, nameGoldenOf(t, place, ordinary[place])), plain, name)
			assert.JSONEq(t, want, mustJSON(t, got), "%s as %s", name, place)
		}
	}
}

func TestInheritedNames_GoldenFixture(t *testing.T) {
	const path = "testdata/inherited_names_golden.json"
	var goldens []nameGolden
	for _, name := range inheritedNames {
		histories := nameHistories(name)
		for _, place := range slices.Sorted(maps.Keys(histories)) {
			goldens = append(goldens, nameGoldenOf(t, place+" "+name, histories[place]))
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

package crdt

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/xraph/grove/hook"
)

func nested(levels int) string {
	return strings.Repeat("[", levels) + strings.Repeat("]", levels)
}

func TestNestsDeeper(t *testing.T) {
	assert.False(t, tooDeep([]byte(nested(maxValueDepth))))
	assert.True(t, tooDeep([]byte(nested(maxValueDepth+1))))
	assert.True(t, tooDeep([]byte(strings.Repeat(`{"a":`, maxValueDepth+1)+"1"+strings.Repeat("}", maxValueDepth+1))))
	assert.False(t, tooDeep([]byte("["+strings.Repeat("[],{},", maxValueDepth)+"1]")), "next to each other")
	assert.False(t, tooDeep([]byte(`"`+strings.Repeat(`[\"`, 3*maxValueDepth)+`"`)), "in a string")
	assert.True(t, tooDeep([]byte(`["\\",`+nested(maxValueDepth)+`]`)), "after a string that ends in a backslash")
}

func deepOp(typ, body string) string {
	return fmt.Sprintf(`{"table":"notes","pk":"1","field":"f","crdt_type":%q,"hlc":{"ts":"5","c":0,"node":"a"},"node_id":"a",%s}`, typ, body)
}

func deepRequest(p *Plugin, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	NewHTTPHandler(p).ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodPost, path, strings.NewReader(body)))
	return w
}

// A value that is stored but cannot be sent would keep every pull of its
// table from being answered.
func TestDepth_APushThatIsTooDeepIsRefused(t *testing.T) {
	path := func(parts int) string { return strings.TrimSuffix(strings.Repeat("p.", parts), ".") }
	for name, op := range map[string]func(over int) string{
		"register": func(over int) string { return deepOp("lww", `"value":`+nested(maxValueDepth+over)) },
		"set": func(over int) string {
			return deepOp("set", `"set_op":{"op":"add","elements":[`+nested(maxValueDepth+over)+`]}`)
		},
		"list": func(over int) string {
			return deepOp("list", `"list_op":{"op":"insert","value":`+nested(maxValueDepth+over)+`}`)
		},
		"document": func(over int) string {
			return deepOp("document", `"value":{"path":"p","value":`+nested(maxValueDepth+over)+`}`)
		},
		"document path": func(over int) string {
			return deepOp("document", `"value":{"path":"`+path(maxPathParts+over)+`","value":`+nested(maxValueDepth)+`}`)
		},
		"text attribute": func(over int) string {
			return deepOp("text", `"text_op":{"op":"format","spans":[],"attrs":{"b":`+nested(maxValueDepth+over)+`}}`)
		},
	} {
		t.Run(name, func(t *testing.T) {
			p, _ := newMemPlugin(t)
			for _, over := range []int{1, 9000} {
				w := deepRequest(p, "/push", `{"node_id":"a","changes":[`+op(over)+`]}`)
				assert.Equal(t, http.StatusUnprocessableEntity, w.Code, w.Body)
				assert.Contains(t, w.Body.String(), "more than")
				var c ChangeRecord
				require.NoError(t, json.Unmarshal([]byte(op(over)), &c))
				_, err := ApplyChange(nil, nil, &c)
				assert.ErrorContains(t, err, "more than")
			}
			w := deepRequest(p, "/push", `{"node_id":"a","changes":[`+op(0)+`]}`)
			require.Equal(t, http.StatusOK, w.Code, w.Body)
			var pulled PullResponse
			w = deepRequest(p, "/pull", `{"tables":["notes"],"node_id":"z"}`)
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &pulled))
			require.Len(t, pulled.Changes, 1)
			assert.NoError(t, pulled.Changes[0].checkDepth())
		})
	}
}

// deepStates are states older versions store, each with one part too deep.
var deepStates = map[string]struct {
	typ   string
	body  func(value string) string
	value string // what is left
}{
	"register": {"lww", func(v string) string { return `"value":` + v }, `null`},
	"list item": {"list", func(v string) string {
		return `"list_state":{"nodes":{"` + misplacedKey + `":` + misplacedNode(1, 0, v, "") + `,"HLC{ts:2 c:0 node:a}":` + misplacedNode(2, 1, `"y"`, "") + `}}`
	}, `[null,"y"]`},
	"set element": {"set", func(v string) string {
		return `"set_state":{"entries":{"` + v + `":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}],"\"b\"":[{"node":"a","hlc":{"ts":"1","c":0,"node":"a"}}]},"removed":{}}`
	}, `["b"]`},
	"document field":  {"document", func(v string) string { return nestedMalformed("lww", `"value":`+v) }, `{"p":null}`},
	"copy of a value": {"counter", func(v string) string { return `"value":` + v + `,"counter_state":{"inc":{"a":2},"dec":{}}` }, `2`},
	"copy in a document": {"document", func(v string) string {
		return nestedMalformed("counter", `"value":`+v+`,"counter_state":{"inc":{"a":2},"dec":{}}`)
	}, `{"p":2}`},
	"text attribute": {"text", func(v string) string {
		return `"text_state":{"frags":{"` + misplacedKey + `":[` + strings.TrimSuffix(misplacedFrag(1, 0, "abc"), "}") + `,"attrs":{"b":{"value":` + v + `,"hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a"}}}]}}`
	}, `"abc"`},
	"document path": {"document", func(v string) string {
		return strings.Replace(nestedMalformed("lww", `"value":1`), `"p"`, `"p":{"type":"lww","hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a","value":1},"`+strings.Repeat("p.", len(v))+`"`, 1)
	}, `{"p":1}`},
}

// A record that v1.10.6 stored must not stop the pulls either, nor a Syncer.
func TestDepth_AStoredStateThatIsTooDeep(t *testing.T) {
	for name, tc := range deepStates {
		for _, levels := range []int{maxValueDepth + 1, 9990, 9999} {
			t.Run(fmt.Sprintf("%s, %d levels", name, levels), func(t *testing.T) {
				p, rows := newMemPlugin(t)
				state := `{"type":"` + tc.typ + `","hlc":{"ts":"5","c":0,"node":"a"},"node_id":"a",` + tc.body(nested(levels)) + `}`
				if !json.Valid([]byte(state)) {
					t.Skip("Go cannot read that many levels, so no version stored it")
				}
				rows.tables["notes"] = map[string]*memRow{"k": {pk: "1", field: "f", node: "a", ts: 5, state: json.RawMessage(state)}}

				w := deepRequest(p, "/pull", `{"tables":["notes"],"node_id":"z"}`)
				var pulled PullResponse
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &pulled))
				require.Len(t, pulled.Changes, 1)
				assert.Less(t, w.Body.Len(), 1000)
				if tc.typ == "lww" {
					assert.Equal(t, "null", string(pulled.Changes[0].Value))
				} else {
					assert.Empty(t, pulled.Changes[0].Value, "a copy goes away")
				}

				down, _ := newMemPlugin(t)
				old := []ChangeRecord{{Table: "notes", PK: "1", Field: "f", CRDTType: CRDTType(tc.typ), HLC: applyHLC(5, "a"), NodeID: "a", State: pulled.Changes[0].State}}
				if tc.typ == "lww" {
					old[0].Value = json.RawMessage(nested(levels)) // An older server sends it.
				}
				_, err := NewSyncer(down, WithTransport(&cannedPeer{changes: old}), WithSyncTables("notes"), WithRetry(0, 0, 0)).Sync(t.Context())
				require.NoError(t, err)
				for _, plugin := range []*Plugin{p, down} {
					st, err := plugin.Inspect(t.Context(), "notes", "1")
					require.NoError(t, err)
					fs := st.Fields["f"]
					var value any
					switch fs.Type {
					case TypeText:
						value = fs.TextState.Value()
						assert.Len(t, fs.TextState.Delta(), 1)
						assert.Empty(t, fs.TextState.Delta()[0].Attributes)
					case TypeDocument:
						value = fs.DocState.Resolve()
					default:
						value = resolveFieldValue(fs)
					}
					assert.JSONEq(t, tc.value, mustJSON(t, value))
				}
			})
		}
	}
}

// Next to a full state the value is only a copy, and nothing reads it.
func TestDepth_ADeepCopyNextToAStateIsNoReasonToRefuse(t *testing.T) {
	c := ChangeRecord{CRDTType: TypeCounter, HLC: applyHLC(1, "a"), NodeID: "a", Value: json.RawMessage(nested(maxValueDepth + 1)), State: malformedState(t, "counter", `"counter_state":{"inc":{"a":2}}`)}
	fs, err := ApplyChange(nil, nil, &c)
	require.NoError(t, err)
	assert.Equal(t, int64(2), CounterFromFieldState(fs).Value())
}

// The server's own write reports it, as nobody would get the value.
func TestDepth_AnOwnWriteThatIsTooDeepIsAnError(t *testing.T) {
	deep := json.RawMessage(nested(maxValueDepth + 1))
	for typ, value := range map[string]any{
		"lww": deep, "set": []any{deep}, "list": []any{deep},
		"document": map[string]any{"p": deep},
	} {
		p, _ := newMemPlugin(t)
		err := p.AfterMutation(t.Context(), crdtQC(hook.OpUpdate, "1", map[string]string{"f": typ}), map[string]any{"f": value}, nil)
		assert.ErrorIs(t, err, errTooDeep, typ)
	}
	_, err := marshalValue(func() {})
	require.Error(t, err)
	assert.ErrorIs(t, NewDocumentCRDTState().SetField(strings.Repeat("p.", maxPathParts), 1, applyHLC(1, "a"), "a"), errPathTooLong)
}

func TestDepth_PresenceThatIsTooDeepIsRefused(t *testing.T) {
	p, _ := newMemPlugin(t)
	ctrl := NewSyncController(p, WithPresenceEnabled(true))
	t.Cleanup(ctrl.Close)
	_, err := ctrl.HandlePresenceUpdate(t.Context(), &PresenceUpdate{NodeID: "a", Topic: "room", Data: json.RawMessage(nested(maxValueDepth + 1))})
	require.ErrorIs(t, err, errTooDeep)
	_, err = ctrl.HandlePresenceUpdate(t.Context(), &PresenceUpdate{NodeID: "a", Topic: "room", Data: json.RawMessage(nested(maxValueDepth))})
	require.NoError(t, err)
}

func TestFieldState_ReportsWhatItCannotRead(t *testing.T) {
	assert.Error(t, json.Unmarshal([]byte(`{"node_id":1}`), &FieldState{}))
}

func TestWriteResponse_ReportsWhatItCannotEncode(t *testing.T) {
	w := httptest.NewRecorder()
	writeResponse(w, json.RawMessage(`{`))
	assert.Equal(t, http.StatusInternalServerError, w.Code)
	assert.Contains(t, w.Body.String(), "encode response")
}

func TestWebSocket_ReportsWhatItCannotEncode(t *testing.T) {
	conn := &cycleConn{}
	h := NewWebSocketHandler(nil, conn, nil)
	h.sendResponse("r1", WSPullResponse, json.RawMessage(`{`))
	require.Len(t, conn.out, 1)
	assert.Contains(t, conn.out[0], "encode response")
	assert.Contains(t, conn.out[0], `"r1"`)
}

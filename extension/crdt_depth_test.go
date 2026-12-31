package extension

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xraph/forge"

	"github.com/xraph/grove/crdt"
)

// A value that nests too deep is refused for good, so the status has to tell a
// client that trying again is no use.
func TestCRDTRoutesRefuseAValueThatIsTooDeep(t *testing.T) {
	r := forge.NewRouter()
	ctrl := crdt.NewSyncController(crdt.New(crdt.WithNodeID("test")), crdt.WithPresenceEnabled(true), crdt.WithRoomManager(true))
	t.Cleanup(ctrl.Close)
	if err := (&crdtForgeController{ctrl: ctrl}).Routes(r); err != nil {
		t.Fatal(err)
	}
	do := func(method, path, body string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), method, "/sync"+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(w, req)
		if w.Code != want {
			t.Errorf("%s %s answers %d %.100s, want %d", method, path, w.Code, w.Body, want)
		}
	}
	for _, levels := range []int{500, 501} {
		want := func(ok int) int {
			if levels > 500 {
				return http.StatusUnprocessableEntity
			}
			return ok
		}
		deep := strings.Repeat("[", levels) + strings.Repeat("]", levels)
		do("POST", "/rooms", fmt.Sprintf(`{"id":"r%d","metadata":%s}`, levels, deep), want(201))
		do("POST", "/rooms/r500/join", `{"node_id":"n","data":`+deep+`}`, want(200))
		do("PUT", "/rooms/r500/metadata", deep, want(204))
		do("POST", "/presence", `{"node_id":"n","topic":"r500","data":`+deep+`}`, want(200))
	}
	do("PUT", "/rooms/none/metadata", `{}`, 404)
	do("GET", "/rooms", "", 200)
}

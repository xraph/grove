package crdt

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// maxValueDepth is how many arrays and objects a value can nest in one
// another. Go encodes 10,000 levels at most, so a value just below that could
// be stored and then kept every pull of its table from being encoded, and
// clients run out of stack well before that.
const maxValueDepth = 500

// maxPathParts is how many parts a document path can have. Each part is a
// nested object once the document is resolved.
const maxPathParts = 100

var errTooDeep = fmt.Errorf("crdt: value nested more than %d levels deep", maxValueDepth)

var errPathTooLong = fmt.Errorf("crdt: document path has more than %d parts", maxPathParts)

// nestsDeeper reports whether raw, which is valid JSON, nests arrays and
// objects more than limit levels deep.
func nestsDeeper(raw []byte, limit int) bool {
	if bytes.Count(raw, []byte("["))+bytes.Count(raw, []byte("{")) <= limit {
		return false // The usual case, and much faster than the loop.
	}
	depth, inString := 0, false
	for i := 0; i < len(raw); i++ {
		switch c := raw[i]; {
		case inString && c == '\\':
			i++
		case c == '"':
			inString = !inString
		case inString:
		case c == '[' || c == '{':
			depth++
			if depth > limit {
				return true
			}
		case c == ']' || c == '}':
			depth--
		}
	}
	return false
}

func tooDeep(raw []byte) bool { return nestsDeeper(raw, maxValueDepth) }

// shallowValue returns raw, or null when that is nested too deep.
func shallowValue(raw json.RawMessage) json.RawMessage {
	if tooDeep(raw) {
		return json.RawMessage("null")
	}
	return raw
}

func pathTooLong(path string) bool { return strings.Count(path, ".") >= maxPathParts }

var errNotJSON = errors.New("crdt: value is not JSON")

// checkJSON reports presence data or room metadata that no answer could carry.
// The error matches ErrPushRejected, as no retry changes it.
func checkJSON(raw json.RawMessage) error {
	switch {
	case tooDeep(raw):
		return &pushRejectedError{errTooDeep}
	case len(raw) > 0 && !json.Valid(raw):
		return &pushRejectedError{errNotJSON}
	}
	return nil
}

// refusedStatus is the HTTP status for an error: 422 when the server refused
// what it was sent, and other when it was something else.
func refusedStatus(err error, other int) int {
	if errors.Is(err, ErrPushRejected) {
		return http.StatusUnprocessableEntity
	}
	return other
}

// marshalValue encodes a value this server writes itself.
func marshalValue(value any) (json.RawMessage, error) {
	raw, err := json.Marshal(value)
	if err == nil && tooDeep(raw) {
		return nil, errTooDeep
	}
	return raw, err
}

// checkDepth reports whether a change carries a value that is nested too deep,
// or a document path with too many parts. A full state is not checked: reading
// it already left out what is too deep. The value next to it is only a copy of
// what it holds, and in a document that copy can have any field, "path" too.
func (c *ChangeRecord) checkDepth() error {
	if c.State != nil {
		return nil
	}
	limit := maxValueDepth
	if c.CRDTType == TypeDocument {
		limit++ // The value is in an object with its path.
	}
	deep := nestsDeeper(c.Value, limit)
	if c.SetOp != nil {
		deep = deep || nestsDeeper(c.SetOp.Elements, maxValueDepth+1)
	}
	if c.ListOp != nil {
		deep = deep || tooDeep(c.ListOp.Value)
	}
	if c.TextOp != nil {
		for _, value := range c.TextOp.Attrs {
			deep = deep || tooDeep(value)
		}
	}
	if deep {
		return errTooDeep
	}
	var op documentPathOp
	if c.CRDTType == TypeDocument && json.Unmarshal(c.Value, &op) == nil && pathTooLong(op.Path) {
		return errPathTooLong
	}
	return nil
}

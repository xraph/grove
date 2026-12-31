package crdt

import (
	"encoding/json"
	"fmt"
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
	if len(raw) <= 2*limit {
		return false // Every level takes two bytes.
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
// it already left out what is too deep.
func (c *ChangeRecord) checkDepth() error {
	limit := maxValueDepth
	if c.CRDTType == TypeDocument {
		limit++ // The value is in an object with its path.
	}
	deep := nestsDeeper(c.Value, limit) && c.State == nil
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

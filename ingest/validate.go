package ingest

import (
	"bytes"
	"encoding/json"
	"errors"
	"unicode/utf8"
)

// Validation errors. Every rejected record is dropped individually and
// reported with its line number and stream offset; later records on the same
// connection are unaffected.
var (
	// ErrInvalidUTF8: the record contains bytes that are not valid UTF-8.
	// (encoding/json would silently replace them with U+FFFD, so this is
	// checked separately and rejected instead.)
	ErrInvalidUTF8 = errors.New("invalid UTF-8")
	// ErrEmpty: the record is empty or only JSON whitespace.
	ErrEmpty = errors.New("empty record")
	// ErrNotObject: the record is valid JSON but its top-level value is not
	// an object (array, string, number, boolean or null).
	ErrNotObject = errors.New("top-level JSON value is not an object")
	// ErrInvalidJSON: the record is not well-formed JSON.
	ErrInvalidJSON = errors.New("invalid JSON")
)

// Validate reports whether rec is an acceptable record: valid UTF-8 and a
// well-formed JSON value whose top level is an object.
//
// Defined acceptance details (matching Go's encoding/json exactly):
//   - Duplicate object keys are accepted; the record is forwarded verbatim
//     and any last-wins semantics are the downstream parser's business.
//   - Lone-surrogate \uD800–\uDFFF escapes are accepted and forwarded
//     verbatim as raw bytes (no decoding, no U+FFFD replacement).
//   - Raw U+2028/U+2029 inside strings are accepted and forwarded verbatim.
func Validate(rec []byte) error {
	if !utf8.Valid(rec) {
		return ErrInvalidUTF8
	}
	// JSON whitespace is space, tab, CR, LF; a record cannot contain LF,
	// and the splitter already stripped a single trailing CR.
	t := bytes.Trim(rec, " \t\r")
	if len(t) == 0 {
		return ErrEmpty
	}
	if t[0] != '{' {
		if json.Valid(t) {
			return ErrNotObject
		}
		return ErrInvalidJSON
	}
	if !json.Valid(t) {
		return ErrInvalidJSON
	}
	return nil
}

// dropReason maps a validation error to its report reason string.
func dropReason(err error) string {
	switch {
	case errors.Is(err, ErrInvalidUTF8):
		return "invalid_utf8"
	case errors.Is(err, ErrEmpty):
		return "empty_record"
	case errors.Is(err, ErrNotObject):
		return "not_object"
	default:
		return "invalid_json"
	}
}

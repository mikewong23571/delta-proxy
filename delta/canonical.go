package delta

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"unicode/utf8"

	"github.com/mikewong23571/delta-proxy/internal/defaults"
)

// MaxNestingDepth matches the JSON nesting limit used by Go's encoding/json
// scanner. Inputs deeper than this are rejected during validation.
const MaxNestingDepth = 10000

// ErrTooManyNodes is returned when JSON structure complexity exceeds the
// configured node budget.
var ErrTooManyNodes = errors.New("JSON structure exceeds node limit")

// Canonicalize validates JSON data and returns its canonical compact form:
//
//   - object members are sorted by Unicode code point (UTF-8 byte order)
//   - duplicate object keys keep the last value
//   - number and literal tokens are preserved verbatim
//   - strings use minimal escaping with UTF-8 preserved
//   - insignificant whitespace is removed
//
// Number lexemes are not normalized: for example 1e2 and 100 produce
// different canonical bytes. Callers that need equivalent numeric tokens to
// hash identically must normalize the payload before sending it.
func Canonicalize(data []byte) ([]byte, error) {
	return CanonicalizeWithLimit(data, defaults.MaxJSONNodes)
}

// CanonicalizeWithLimit is Canonicalize with a maximum JSON token/node count.
// Values with non-positive maxNodes use the default limit.
func CanonicalizeWithLimit(data []byte, maxNodes int) ([]byte, error) {
	if !utf8.Valid(data) {
		return nil, errors.New("invalid UTF-8")
	}
	if maxNodes <= 0 {
		maxNodes = defaults.MaxJSONNodes
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var buf bytes.Buffer
	nodes := 0
	if err := writeCanonical(&buf, dec, 0, &nodes, maxNodes); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		if err == nil {
			return nil, errors.New("extra data after JSON value")
		}
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeCanonical(buf *bytes.Buffer, dec *json.Decoder, depth int, nodes *int, maxNodes int) error {
	if depth > MaxNestingDepth {
		return errors.New("JSON nesting depth exceeded")
	}
	*nodes++
	if *nodes > maxNodes {
		return ErrTooManyNodes
	}
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	switch t := tok.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if t {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case string:
		writeJSONString(buf, t)
	case json.Number:
		buf.WriteString(t.String())
	case json.Delim:
		switch t {
		case '{':
			members := make(map[string][]byte)
			for dec.More() {
				keyTok, err := dec.Token()
				if err != nil {
					return err
				}
				key, ok := keyTok.(string)
				if !ok {
					return errors.New("invalid object key")
				}
				var val bytes.Buffer
				if err := writeCanonical(&val, dec, depth+1, nodes, maxNodes); err != nil {
					return err
				}
				members[key] = val.Bytes()
			}
			end, err := dec.Token()
			if err != nil {
				return err
			}
			if end != json.Delim('}') {
				return errors.New("invalid object terminator")
			}
			keys := make([]string, 0, len(members))
			for k := range members {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			buf.WriteByte('{')
			for i, k := range keys {
				if i > 0 {
					buf.WriteByte(',')
				}
				writeJSONString(buf, k)
				buf.WriteByte(':')
				buf.Write(members[k])
			}
			buf.WriteByte('}')
		case '[':
			buf.WriteByte('[')
			first := true
			for dec.More() {
				if !first {
					buf.WriteByte(',')
				}
				first = false
				if err := writeCanonical(buf, dec, depth+1, nodes, maxNodes); err != nil {
					return err
				}
			}
			end, err := dec.Token()
			if err != nil {
				return err
			}
			if end != json.Delim(']') {
				return errors.New("invalid array terminator")
			}
			buf.WriteByte(']')
		default:
			return errors.New("unexpected delimiter")
		}
	default:
		return errors.New("unsupported token")
	}
	return nil
}

func writeJSONString(buf *bytes.Buffer, s string) {
	const hex = "0123456789abcdef"
	buf.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			buf.WriteString(`\"`)
		case '\\':
			buf.WriteString(`\\`)
		case '\b':
			buf.WriteString(`\b`)
		case '\f':
			buf.WriteString(`\f`)
		case '\n':
			buf.WriteString(`\n`)
		case '\r':
			buf.WriteString(`\r`)
		case '\t':
			buf.WriteString(`\t`)
		default:
			if r < 0x20 {
				buf.WriteString(`\u00`)
				buf.WriteByte(hex[r>>4])
				buf.WriteByte(hex[r&0xf])
			} else {
				buf.WriteRune(r)
			}
		}
	}
	buf.WriteByte('"')
}

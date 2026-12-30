package delta

import (
	"bytes"
	"encoding/json"
	"errors"
	"unicode/utf8"

	"github.com/mikewong23571/delta-proxy/internal/defaults"
)

// Document is an ordered top-level JSON object whose member values are kept
// as raw JSON bytes. Untouched members are forwarded byte-for-byte; only
// whitespace between members is compacted on serialization.
type Document struct {
	members []documentMember
	index   map[string]int
}

type documentMember struct {
	key string
	val []byte
}

// ParseDocument validates that data is a JSON object and indexes its top-level
// members. Member values alias data and must not be mutated.
func ParseDocument(data []byte) (*Document, error) {
	return ParseDocumentWithLimit(data, defaults.MaxJSONNodes)
}

// ParseDocumentWithLimit is ParseDocument with a maximum JSON node budget.
func ParseDocumentWithLimit(data []byte, maxNodes int) (*Document, error) {
	if !utf8.Valid(data) {
		return nil, errors.New("invalid UTF-8")
	}
	if !json.Valid(data) {
		return nil, errors.New("invalid JSON")
	}
	if maxNodes <= 0 {
		maxNodes = defaults.MaxJSONNodes
	}
	if err := countJSONNodes(data, maxNodes); err != nil {
		return nil, err
	}
	doc := &Document{index: make(map[string]int)}
	i := skipSpace(data, 0)
	if i >= len(data) || data[i] != '{' {
		return nil, errors.New("JSON document must be an object")
	}
	i = skipSpace(data, i+1)
	if i < len(data) && data[i] == '}' {
		return doc, nil
	}
	for {
		i = skipSpace(data, i)
		if i >= len(data) || data[i] != '"' {
			return nil, errors.New("invalid object key")
		}
		keyStart := i
		i = scanStringEnd(data, i)
		var key string
		if err := json.Unmarshal(data[keyStart:i], &key); err != nil {
			return nil, err
		}
		i = skipSpace(data, i)
		if i >= len(data) || data[i] != ':' {
			return nil, errors.New("expected ':' after object key")
		}
		i = skipSpace(data, i+1)
		if i >= len(data) {
			return nil, errors.New("unexpected end of object")
		}
		valStart := i
		i = skipValue(data, i)
		valEnd := i
		doc.setRaw(key, data[valStart:valEnd])
		i = skipSpace(data, i)
		if i >= len(data) {
			return nil, errors.New("unterminated object")
		}
		switch data[i] {
		case ',':
			i++
		case '}':
			return doc, nil
		default:
			return nil, errors.New("unexpected character in object")
		}
	}
}

func (d *Document) setRaw(key string, val []byte) {
	if idx, ok := d.index[key]; ok {
		d.members[idx].val = val
		return
	}
	d.index[key] = len(d.members)
	d.members = append(d.members, documentMember{key: key, val: val})
}

// Get returns the raw JSON value for key.
func (d *Document) Get(key string) ([]byte, bool) {
	if d == nil {
		return nil, false
	}
	idx, ok := d.index[key]
	if !ok {
		return nil, false
	}
	return d.members[idx].val, true
}

// Has reports whether key exists.
func (d *Document) Has(key string) bool {
	_, ok := d.Get(key)
	return ok
}

// Set replaces an existing member value or appends a new member. raw must be
// valid UTF-8 JSON. The caller must not mutate raw afterwards.
func (d *Document) Set(key string, raw []byte) error {
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return errors.New("value must be valid JSON")
	}
	d.setRaw(key, raw)
	return nil
}

// Delete removes a member, preserving the order of the remaining members.
func (d *Document) Delete(key string) bool {
	idx, ok := d.index[key]
	if !ok {
		return false
	}
	d.members = append(d.members[:idx], d.members[idx+1:]...)
	d.rebuildIndex()
	return true
}

// Clone returns a copy of the document structure. Raw value slices are shared
// and must be treated as immutable.
func (d *Document) Clone() *Document {
	out := &Document{
		members: make([]documentMember, len(d.members)),
		index:   make(map[string]int, len(d.index)),
	}
	copy(out.members, d.members)
	for k, v := range d.index {
		out.index[k] = v
	}
	return out
}

// Bytes serializes the object compactly, preserving member order and raw
// member values.
func (d *Document) Bytes() []byte {
	size := 2
	for _, m := range d.members {
		size += len(m.val) + len(m.key) + 4
	}
	buf := bytes.NewBuffer(make([]byte, 0, size))
	buf.WriteByte('{')
	for i, m := range d.members {
		if i > 0 {
			buf.WriteByte(',')
		}
		writeJSONString(buf, m.key)
		buf.WriteByte(':')
		buf.Write(m.val)
	}
	buf.WriteByte('}')
	return buf.Bytes()
}

func (d *Document) rebuildIndex() {
	d.index = make(map[string]int, len(d.members))
	for i, m := range d.members {
		d.index[m.key] = i
	}
}

// SplitArray splits a JSON array into its raw element slices. Element bytes
// are returned verbatim without surrounding whitespace.
func SplitArray(raw []byte) ([][]byte, error) {
	return SplitArrayWithLimit(raw, defaults.MaxJSONNodes)
}

// SplitArrayWithLimit is SplitArray with a maximum JSON node budget.
func SplitArrayWithLimit(raw []byte, maxNodes int) ([][]byte, error) {
	if !utf8.Valid(raw) {
		return nil, errors.New("invalid UTF-8")
	}
	if !json.Valid(raw) {
		return nil, errors.New("invalid JSON array")
	}
	if maxNodes <= 0 {
		maxNodes = defaults.MaxJSONNodes
	}
	if err := countJSONNodes(raw, maxNodes); err != nil {
		return nil, err
	}
	i := skipSpace(raw, 0)
	if i >= len(raw) || raw[i] != '[' {
		return nil, errors.New("value is not a JSON array")
	}
	i = skipSpace(raw, i+1)
	if i < len(raw) && raw[i] == ']' {
		return [][]byte{}, nil
	}
	out := [][]byte{}
	for {
		i = skipSpace(raw, i)
		if i >= len(raw) {
			return nil, errors.New("unterminated array")
		}
		start := i
		i = skipValue(raw, i)
		out = append(out, raw[start:i])
		i = skipSpace(raw, i)
		if i >= len(raw) {
			return nil, errors.New("unterminated array")
		}
		switch raw[i] {
		case ',':
			i++
		case ']':
			return out, nil
		default:
			return nil, errors.New("unexpected character in array")
		}
	}
}

// JoinArray serializes raw JSON elements as a compact JSON array, preserving
// each element's bytes verbatim.
func JoinArray(elems [][]byte) []byte {
	if len(elems) == 0 {
		return []byte("[]")
	}
	size := 2
	for _, e := range elems {
		size += len(e) + 1
	}
	buf := bytes.NewBuffer(make([]byte, 0, size))
	buf.WriteByte('[')
	for i, e := range elems {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(e)
	}
	buf.WriteByte(']')
	return buf.Bytes()
}

// IsNull reports whether raw is the JSON literal null.
func IsNull(raw []byte) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func countJSONNodes(data []byte, maxNodes int) error {
	nodes := 0
	for i := 0; i < len(data); {
		c := data[i]
		switch c {
		case ' ', '\t', '\n', '\r', '{', '}', '[', ']', ',', ':':
			i++
		case '"':
			nodes++
			if nodes > maxNodes {
				return ErrTooManyNodes
			}
			i = scanStringEnd(data, i)
		default:
			nodes++
			if nodes > maxNodes {
				return ErrTooManyNodes
			}
			for i < len(data) {
				c = data[i]
				if c == ' ' || c == '\t' || c == '\n' || c == '\r' ||
					c == '{' || c == '}' || c == '[' || c == ']' || c == ',' || c == ':' || c == '"' {
					break
				}
				i++
			}
		}
	}
	return nil
}

func skipSpace(data []byte, i int) int {
	for i < len(data) {
		switch data[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

func scanStringEnd(data []byte, i int) int {
	// data[i] is the opening quote of a valid JSON string.
	i++
	for i < len(data) {
		switch data[i] {
		case '\\':
			i += 2
		case '"':
			return i + 1
		default:
			i++
		}
	}
	return i
}

func skipValue(data []byte, i int) int {
	switch data[i] {
	case '"':
		return scanStringEnd(data, i)
	case '{', '[':
		depth := 0
		for i < len(data) {
			switch data[i] {
			case '"':
				i = scanStringEnd(data, i)
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1
				}
			}
			i++
		}
		return i
	default:
		for i < len(data) {
			switch data[i] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return i
			}
			i++
		}
		return i
	}
}

package delta

import (
	"bytes"
	"strings"
	"testing"
)

func TestDocumentPreservesRawValues(t *testing.T) {
	raw := `{ "model" : "m" , "seed" : 1e2 , "precise" : 12345678901234567890.5 ,
		"escaped" : "\u0041\/" , "messages" : [ {"role":"user"} ] }`
	doc, err := ParseDocument([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	out := string(doc.Bytes())
	for _, want := range []string{`"seed":1e2`, `"precise":12345678901234567890.5`, `"escaped":"\u0041\/"`, `"messages":[ {"role":"user"} ]`} {
		if !strings.Contains(out, want) {
			t.Fatalf("serialized document missing raw value %q:\n%s", want, out)
		}
	}
	seed, ok := doc.Get("seed")
	if !ok || string(seed) != "1e2" {
		t.Fatalf("seed raw = %q ok=%v", seed, ok)
	}
	if !doc.Has("model") || doc.Has("missing") {
		t.Fatal("Has mismatch")
	}
	if got, _ := doc.Get("missing"); got != nil {
		t.Fatal("missing value not nil")
	}
}

func TestDocumentDuplicateKeysLastWins(t *testing.T) {
	doc, err := ParseDocument([]byte(`{"a":1,"b":2,"a":3}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(doc.Bytes()); got != `{"a":3,"b":2}` {
		t.Fatalf("bytes = %s", got)
	}
}

func TestDocumentSetDeleteClone(t *testing.T) {
	doc, err := ParseDocument([]byte(`{"b":1,"a":{"x":true},"c":[1,2]}`))
	if err != nil {
		t.Fatal(err)
	}
	clone := doc.Clone()
	if err := clone.Set("b", []byte(`"changed"`)); err != nil {
		t.Fatal(err)
	}
	clone.Delete("c")
	if err := clone.Set("d", []byte("null")); err != nil {
		t.Fatal(err)
	}
	if got := string(clone.Bytes()); got != `{"b":"changed","a":{"x":true},"d":null}` {
		t.Fatalf("clone bytes = %s", got)
	}
	if got := string(doc.Bytes()); got != `{"b":1,"a":{"x":true},"c":[1,2]}` {
		t.Fatalf("original mutated: %s", got)
	}
	if clone.Delete("missing") {
		t.Fatal("Delete returned true for missing key")
	}
	if err := clone.Set("bad", []byte("{")); err == nil {
		t.Fatal("Set accepted invalid JSON")
	}
	if err := doc.Set("new", []byte(`[1]`)); err != nil {
		t.Fatal(err)
	}
	if got := string(doc.Bytes()); got != `{"b":1,"a":{"x":true},"c":[1,2],"new":[1]}` {
		t.Fatalf("append bytes = %s", got)
	}
}

func TestParseDocumentErrors(t *testing.T) {
	for _, raw := range []string{"", "[]", `"str"`, "{", `{"a":}`, `{"a":1}x`, `[1,2]`} {
		if _, err := ParseDocument([]byte(raw)); err == nil {
			t.Errorf("ParseDocument(%q) succeeded", raw)
		}
	}
	// Duplicate keys and unusual number tokens are accepted.
	if _, err := ParseDocument([]byte(`{"a":1,"a":2,"n":1e2}`)); err != nil {
		t.Fatal(err)
	}
}

func TestSplitJoinArrayPreservesElements(t *testing.T) {
	raw := []byte(`[ {"role": "user" , "content": "hi"} , 1e2, "\u0041", [ 1 ] ]`)
	elems, err := SplitArray(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(elems) != 4 {
		t.Fatalf("elements = %d", len(elems))
	}
	if string(elems[0]) != `{"role": "user" , "content": "hi"}` {
		t.Fatalf("elem0 = %q", elems[0])
	}
	if string(elems[1]) != "1e2" || string(elems[2]) != `"\u0041"` || string(elems[3]) != `[ 1 ]` {
		t.Fatalf("raw elements changed: %q %q %q", elems[1], elems[2], elems[3])
	}
	joined := JoinArray(elems)
	if !bytes.Equal(joined, []byte(`[{"role": "user" , "content": "hi"},1e2,"\u0041",[ 1 ]]`)) {
		t.Fatalf("joined = %s", joined)
	}
	if string(JoinArray(nil)) != "[]" {
		t.Fatal("nil array should serialize as []")
	}
	empty, err := SplitArray([]byte("[ ]"))
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty array: %v %v", empty, err)
	}
	for _, bad := range []string{`{"a":1}`, `[`, `[1,]`, `nope`} {
		if _, err := SplitArray([]byte(bad)); err == nil {
			t.Errorf("SplitArray(%q) succeeded", bad)
		}
	}
}

func TestIsNull(t *testing.T) {
	if !IsNull([]byte(" null ")) || IsNull([]byte("false")) || IsNull([]byte("")) {
		t.Fatal("IsNull mismatch")
	}
}

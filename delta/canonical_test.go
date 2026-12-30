package delta

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"unicode/utf8"
)

type vectorFile struct {
	Cases []struct {
		Raw                   string   `json:"raw"`
		Canonical             string   `json:"canonical"`
		ChainFromFullMessages []string `json:"chain_from_full_messages"`
	} `json:"cases"`
	HashCase struct {
		Raw       string   `json:"raw"`
		Chain     []string `json:"chain"`
		ToolsHash string   `json:"tools_hash"`
	} `json:"hash_case"`
}

func loadVectors(t *testing.T) vectorFile {
	t.Helper()
	data, err := os.ReadFile("testdata/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v vectorFile
	if err := json.Unmarshal(data, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestCanonicalizeVectors(t *testing.T) {
	v := loadVectors(t)
	if len(v.Cases) == 0 {
		t.Fatal("empty vector file")
	}
	for i, c := range v.Cases {
		got, err := Canonicalize([]byte(c.Raw))
		if err != nil {
			t.Fatalf("case %d canonicalize: %v", i, err)
		}
		if string(got) != c.Canonical {
			t.Errorf("case %d canonical:\n got %s\nwant %s", i, got, c.Canonical)
		}
		if c.ChainFromFullMessages != nil {
			doc, err := ParseDocument([]byte(c.Raw))
			if err != nil {
				t.Fatal(err)
			}
			rawMsgs, _ := doc.Get("messages")
			msgs, err := SplitArray(rawMsgs)
			if err != nil {
				t.Fatal(err)
			}
			chain, err := PrefixChain(msgs, "")
			if err != nil {
				t.Fatal(err)
			}
			if strings.Join(chain, ",") != strings.Join(c.ChainFromFullMessages, ",") {
				t.Errorf("case %d chain:\n got %v\nwant %v", i, chain, c.ChainFromFullMessages)
			}
		}
	}
}

func TestHashVector(t *testing.T) {
	v := loadVectors(t)
	hc := v.HashCase
	doc, err := ParseDocument([]byte(hc.Raw))
	if err != nil {
		t.Fatal(err)
	}
	rawMsgs, _ := doc.Get("messages")
	msgs, err := SplitArray(rawMsgs)
	if err != nil {
		t.Fatal(err)
	}
	chain, err := PrefixChain(msgs, "")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(chain, ",") != strings.Join(hc.Chain, ",") {
		t.Fatalf("chain:\n got %v\nwant %v", chain, hc.Chain)
	}
	rawTools, _ := doc.Get("tools")
	toolsHash, err := ToolsHash(rawTools)
	if err != nil {
		t.Fatal(err)
	}
	if toolsHash != hc.ToolsHash {
		t.Fatalf("tools hash = %s, want %s", toolsHash, hc.ToolsHash)
	}
}

func TestPrefixChainContinuation(t *testing.T) {
	msgs := [][]byte{
		[]byte(`{"role":"user","content":"a"}`),
		[]byte(`{"role":"assistant","content":"b"}`),
		[]byte(`{"role":"user","content":"c"}`),
	}
	full, err := PrefixChain(msgs, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(full) != 3 {
		t.Fatalf("len = %d", len(full))
	}
	for _, id := range full {
		if !ValidID(id) {
			t.Fatalf("invalid id %q", id)
		}
	}
	cont, err := PrefixChain(msgs[1:], full[0])
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(cont, ",") != strings.Join(full[1:], ",") {
		t.Fatalf("continuation mismatch: %v vs %v", cont, full[1:])
	}
	again, _ := PrefixChain(msgs, "")
	if strings.Join(again, ",") != strings.Join(full, ",") {
		t.Fatal("empty parent must use root chain")
	}
}

func TestHashCanonicalizationIsStable(t *testing.T) {
	a := []byte(`{"a":1,"b":2}`)
	b := []byte(`{ "b" : 2 , "a" : 1 }`)
	ca, err := Canonicalize(a)
	if err != nil {
		t.Fatal(err)
	}
	cb, err := Canonicalize(b)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(ca, cb) {
		t.Fatalf("canonical forms differ: %s vs %s", ca, cb)
	}
	// Number lexemes are intentionally preserved, so semantically equal but
	// syntactically different numbers produce different hashes.
	n1, _ := Canonicalize([]byte(`{"n":100}`))
	n2, _ := Canonicalize([]byte(`{"n":1e2}`))
	if bytes.Equal(n1, n2) {
		t.Fatal("expected number lexemes to be preserved")
	}
}

func TestCanonicalizeInvalidAndDepth(t *testing.T) {
	bad := [][]byte{
		[]byte(""),
		[]byte("{"),
		[]byte("{} {}"),
		[]byte(`{"a":}`),
		{0xff, 0xfe},
		[]byte("\"\xff\""),
		[]byte(strings.Repeat("[", MaxNestingDepth+2) + strings.Repeat("]", MaxNestingDepth+2)),
	}
	for _, data := range bad {
		if _, err := Canonicalize(data); err == nil {
			t.Errorf("Canonicalize(%q) succeeded, want error", truncate(data))
		}
	}
	ok := []byte(strings.Repeat("[", 200) + strings.Repeat("]", 200))
	if _, err := Canonicalize(ok); err != nil {
		t.Fatalf("depth 200 should be accepted: %v", err)
	}
}

func truncate(b []byte) []byte {
	if len(b) > 32 {
		return b[:32]
	}
	return b
}

func TestNodeLimit(t *testing.T) {
	if _, err := CanonicalizeWithLimit([]byte(`{"a":[1,2,3]}`), 3); !errors.Is(err, ErrTooManyNodes) {
		t.Fatalf("expected node limit error, got %v", err)
	}
	if _, err := CanonicalizeWithLimit([]byte(`{"a":[1,2,3]}`), 100); err != nil {
		t.Fatalf("under limit failed: %v", err)
	}
	if _, err := ParseDocumentWithLimit([]byte(`{"a":1,"b":2,"c":3}`), 3); !errors.Is(err, ErrTooManyNodes) {
		t.Fatalf("ParseDocument limit error = %v", err)
	}
	if _, err := SplitArrayWithLimit([]byte(`[1,2,3,4]`), 3); !errors.Is(err, ErrTooManyNodes) {
		t.Fatalf("SplitArray limit error = %v", err)
	}
}

func TestParseDocumentUTF8(t *testing.T) {
	if _, err := ParseDocument([]byte("{\"a\":\"\xff\"}")); err == nil {
		t.Fatal("invalid UTF-8 accepted")
	}
	if _, err := SplitArray([]byte("[\"\xff\"]")); err == nil {
		t.Fatal("invalid UTF-8 accepted in array")
	}
}

func TestValidID(t *testing.T) {
	if !ValidID(strings.Repeat("0", 64)) || !ValidID(strings.Repeat("abcdef", 10)+"abcd") {
		t.Fatal("valid IDs rejected")
	}
	for _, bad := range []string{"", "abc", strings.Repeat("A", 64), strings.Repeat("g", 64), strings.Repeat("0", 63)} {
		if ValidID(bad) {
			t.Errorf("ValidID(%q) = true", bad)
		}
	}
}

func FuzzCanonicalize(f *testing.F) {
	seeds := []string{
		`{"messages":[{"role":"user","content":"hi"}],"tools":[]}`,
		`{"a":1,"a":2,"b":[1.0,1e2,-0.0,"😀",null,true]}`,
		`[]`, `{}`, `null`, `123`, `"text"`,
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if !utf8.Valid(data) || !json.Valid(data) {
			if _, err := Canonicalize(data); err == nil {
				t.Fatalf("invalid JSON accepted: %q", data)
			}
			return
		}
		canon, err := Canonicalize(data)
		if err != nil {
			t.Fatalf("valid JSON rejected: %v\n%q", err, data)
		}
		if !json.Valid(canon) {
			t.Fatalf("canonical output is not valid JSON: %q", canon)
		}
		again, err := Canonicalize(canon)
		if err != nil {
			t.Fatalf("canonical output failed validation: %v", err)
		}
		if !bytes.Equal(canon, again) {
			t.Fatalf("canonicalization is not idempotent:\n%s\n%s", canon, again)
		}
	})
}

func FuzzParseDocument(f *testing.F) {
	for _, s := range []string{`{"a":1,"b":[1,2]}`, `{"a":1,"a":2}`, `{}`, `[]`, `{"a":"\u0041"}`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		doc, err := ParseDocument(data)
		if err != nil {
			return
		}
		again, err := ParseDocument(doc.Bytes())
		if err != nil {
			t.Fatalf("ParseDocument output invalid: %v\n%s", err, doc.Bytes())
		}
		if string(again.Bytes()) != string(doc.Bytes()) {
			t.Fatalf("ParseDocument round trip changed: %q vs %q", again.Bytes(), doc.Bytes())
		}
	})
}

func FuzzSplitArray(f *testing.F) {
	for _, s := range []string{`[1,2,3]`, `[]`, `[{"a":1}, "x", null]`, `[ 1 , 2 ]`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		elems, err := SplitArray(data)
		if err != nil {
			return
		}
		joined := JoinArray(elems)
		elems2, err := SplitArray(joined)
		if err != nil {
			t.Fatalf("SplitArray output invalid: %v\n%s", err, joined)
		}
		if len(elems2) != len(elems) {
			t.Fatalf("element count changed: %d vs %d", len(elems2), len(elems))
		}
		for i := range elems {
			if string(elems[i]) != string(elems2[i]) {
				t.Fatalf("element %d changed: %q vs %q", i, elems[i], elems2[i])
			}
		}
	})
}

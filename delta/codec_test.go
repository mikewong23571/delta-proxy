package delta

import (
	"bytes"
	"compress/gzip"
	"errors"
	"math/rand"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestCompressRoundTrip(t *testing.T) {
	src := []byte(strings.Repeat(`{"messages":[{"role":"user","content":"你好 hello"}]}`, 100))
	wire, encoding, err := Compress(src, 3)
	if err != nil {
		t.Fatal(err)
	}
	if encoding != "zstd" {
		t.Fatalf("encoding = %q, want zstd", encoding)
	}
	out, err := Decompress(wire, encoding, int64(len(src)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out, src) {
		t.Fatal("round trip mismatch")
	}
	out, err = Decompress(wire, "ZSTD ", 1<<20)
	if err != nil || !bytes.Equal(out, src) {
		t.Fatalf("case-insensitive decode failed: %v", err)
	}
}

func TestCompressInvalidLevel(t *testing.T) {
	for _, level := range []int{-1, 23, 100} {
		if _, _, err := Compress([]byte("x"), level); !errors.Is(err, ErrInvalidCompressionLevel) {
			t.Errorf("level %d error = %v", level, err)
		}
	}
	wire, enc, err := Compress([]byte(""), 3)
	if err != nil || enc != "zstd" || len(wire) == 0 {
		t.Fatalf("empty input compress failed: %q %q %v", wire, enc, err)
	}
	out, err := Decompress(wire, enc, 1)
	if err != nil || len(out) != 0 {
		t.Fatalf("empty input decode failed: %q %v", out, err)
	}
}

func TestDecompressGzipAndIdentity(t *testing.T) {
	src := []byte("gzip body 你好")
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	zw.Write(src)
	zw.Close()

	for _, enc := range []string{"gzip", "GZIP"} {
		out, err := Decompress(buf.Bytes(), enc, 1024)
		if err != nil || !bytes.Equal(out, src) {
			t.Fatalf("gzip decode %q failed: %v", enc, err)
		}
	}
	for _, enc := range []string{"", "identity", " Identity "} {
		out, err := Decompress(src, enc, 1024)
		if err != nil || !bytes.Equal(out, src) {
			t.Fatalf("identity decode %q failed: %v", enc, err)
		}
	}
	if _, err := Decompress(src, "", 4); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("identity limit error = %v", err)
	}
}

func TestDecompressLimitsAndErrors(t *testing.T) {
	src := bytes.Repeat([]byte("a"), 8192)
	wire, enc, _ := Compress(src, 3)
	if _, err := Decompress(wire, enc, 100); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("zstd limit error = %v", err)
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	zw.Write(src)
	zw.Close()
	if _, err := Decompress(buf.Bytes(), "gzip", 100); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("gzip limit error = %v", err)
	}
	if _, err := Decompress([]byte("x"), "br", 100); !errors.Is(err, ErrUnsupportedEncoding) {
		t.Fatalf("unsupported encoding error = %v", err)
	}
	if _, err := Decompress([]byte("not zstd"), "zstd", 100); err == nil {
		t.Fatal("expected corrupt zstd error")
	}
	if _, err := Decompress([]byte("not gzip"), "gzip", 100); err == nil {
		t.Fatal("expected corrupt gzip error")
	}
}

func TestDecoderRejectsLargeWindow(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	payload := make([]byte, 512<<10)
	rng.Read(payload)
	enc, err := zstd.NewWriter(nil, zstd.WithWindowSize(4<<20))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	wire := enc.EncodeAll(payload, nil)
	if _, err := Decompress(wire, "zstd", 64<<10); err == nil {
		t.Fatal("expected window limit error for small maxBytes")
	}
	out, err := Decompress(wire, "zstd", 1<<20)
	if err != nil || !bytes.Equal(out, payload) {
		t.Fatalf("large window decode failed: %v", err)
	}
}

func BenchmarkCompressDecompress(b *testing.B) {
	src := []byte(strings.Repeat(`{"role":"user","content":"hello world"}`, 1000))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wire, enc, err := Compress(src, 3)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := Decompress(wire, enc, int64(len(src))); err != nil {
			b.Fatal(err)
		}
	}
}

package httpwire

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestStripDeltaHeaders(t *testing.T) {
	h := http.Header{}
	h.Set("X-Delta-Prefix-Id", "p")
	h.Set("x-delta-ack-tools", "t")
	h.Set("X-Delta-Custom", "c")
	h.Set("X-Other", "keep")
	StripDeltaHeaders(h)
	if h.Get("X-Delta-Prefix-Id") != "" || h.Get("X-Delta-Ack-Tools") != "" || h.Get("X-Delta-Custom") != "" {
		t.Fatal("delta headers not stripped")
	}
	if h.Get("X-Other") != "keep" {
		t.Fatal("unrelated header removed")
	}
}

func TestRemoveHopByHop(t *testing.T) {
	h := http.Header{}
	h.Set("Connection", "keep-alive, X-Custom-Hop")
	h.Set("Keep-Alive", "timeout=5")
	h.Set("X-Custom-Hop", "1")
	h.Set("Proxy-Authorization", "secret")
	h.Set("Upgrade", "websocket")
	h.Set("X-Keep", "yes")
	RemoveHopByHop(h)
	for _, name := range []string{"Connection", "Keep-Alive", "X-Custom-Hop", "Proxy-Authorization", "Upgrade"} {
		if h.Get(name) != "" {
			t.Errorf("%s should be removed", name)
		}
	}
	if h.Get("X-Keep") != "yes" {
		t.Error("end-to-end header was removed")
	}
}

func TestProblemResponse(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteProblem(rec, http.StatusBadRequest, "bad input")
	res := rec.Result()
	defer res.Body.Close()
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d", res.StatusCode)
	}
	if ct := res.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content-type = %q", ct)
	}
	body := rec.Body.String()
	for _, want := range []string{`"title":"Bad Request"`, `"status":400`, `"detail":"bad input"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("body %q missing %q", body, want)
		}
	}
}

func TestValidateEndpoint(t *testing.T) {
	for _, ok := range []string{"/v1/chat", "/a/b"} {
		if err := ValidateEndpoint(ok); err != nil {
			t.Errorf("ValidateEndpoint(%q) = %v", ok, err)
		}
	}
	for _, bad := range []string{"", "/", "v1/chat", "/v1/chat?x=1", "/v1/chat#f", "/healthz", "/delta/stats", "/delta/flush", "/delta/other"} {
		if err := ValidateEndpoint(bad); err == nil {
			t.Errorf("ValidateEndpoint(%q) succeeded", bad)
		}
	}
}

func TestValidateUpstream(t *testing.T) {
	u, err := ValidateUpstream("http://example.com/base/")
	if err != nil || u.Host != "example.com" {
		t.Fatalf("valid upstream failed: %v %v", u, err)
	}
	for _, bad := range []string{"", "ftp://example.com", "http://", "http://example.com/?x=1", "http://example.com/?", "http://example.com/#frag", "not a url"} {
		if _, err := ValidateUpstream(bad); err == nil {
			t.Errorf("ValidateUpstream(%q) succeeded", bad)
		}
	}
}

func TestValidateRequestPath(t *testing.T) {
	for _, ok := range []string{"/v1/chat", "/v1/items/a%20b", "/a.b/c"} {
		u, _ := url.Parse(ok)
		if err := ValidateRequestPath(u); err != nil {
			t.Errorf("ValidateRequestPath(%q) = %v", ok, err)
		}
	}
	for _, bad := range []string{"/a/../b", "/a/./b", "/v1%2Fchat", "/a%5cb"} {
		u, _ := url.Parse(bad)
		if err := ValidateRequestPath(u); err == nil {
			t.Errorf("ValidateRequestPath(%q) succeeded", bad)
		}
	}
}

func TestDisplayURL(t *testing.T) {
	u, _ := url.Parse("http://user:secret@example.com/base/?x=1#f")
	if got := DisplayURL(u); got != "http://example.com/base/" {
		t.Fatalf("DisplayURL = %q", got)
	}
}

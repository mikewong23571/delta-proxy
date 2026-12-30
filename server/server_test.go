package server

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mikewong23571/delta-proxy/delta"
)

type recordedRequest struct {
	Method           string
	Path             string
	EscapedPath      string
	RawQuery         string
	Host             string
	Header           http.Header
	Body             []byte
	RemoteAddr       string
	ContentLength    int64
	TransferEncoding []string
	Trailer          http.Header
}

type testUpstream struct {
	mu      sync.Mutex
	records []recordedRequest
	respond func(http.ResponseWriter, recordedRequest)
}

func (u *testUpstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	rec := recordedRequest{
		Method:           r.Method,
		Path:             r.URL.Path,
		EscapedPath:      r.URL.EscapedPath(),
		RawQuery:         r.URL.RawQuery,
		Host:             r.Host,
		Header:           r.Header.Clone(),
		Body:             body,
		RemoteAddr:       r.RemoteAddr,
		ContentLength:    r.ContentLength,
		TransferEncoding: append([]string(nil), r.TransferEncoding...),
		Trailer:          r.Trailer.Clone(),
	}
	u.mu.Lock()
	u.records = append(u.records, rec)
	respond := u.respond
	u.mu.Unlock()
	if respond != nil {
		respond(w, rec)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Upstream", "yes")
	fmt.Fprintf(w, `{"len":%d}`, len(body))
}

func (u *testUpstream) recorded() []recordedRequest {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := make([]recordedRequest, len(u.records))
	copy(out, u.records)
	return out
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestServer(t *testing.T, upstreamURL string, mutate func(*Config)) (*Server, *httptest.Server) {
	t.Helper()
	cfg := Config{Upstream: upstreamURL, Logger: discardLogger()}
	if mutate != nil {
		mutate(&cfg)
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	s := httptest.NewServer(srv)
	t.Cleanup(s.Close)
	return srv, s
}

var testClient = &http.Client{Transport: &http.Transport{DisableCompression: true}}

func doRequest(t *testing.T, method, url string, body []byte, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := testClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, data
}

type problem struct {
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail"`
}

func requireProblem(t *testing.T, resp *http.Response, body []byte, status int) problem {
	t.Helper()
	if resp.StatusCode != status {
		t.Fatalf("status = %d, want %d; body=%s", resp.StatusCode, status, body)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content-type = %q", ct)
	}
	var p problem
	if err := json.Unmarshal(body, &p); err != nil {
		t.Fatalf("problem body: %v: %s", err, body)
	}
	if p.Status != status || p.Title == "" {
		t.Fatalf("unexpected problem: %+v", p)
	}
	return p
}

func fetchStats(t *testing.T, base string) Stats {
	t.Helper()
	resp, body := doRequest(t, http.MethodGet, base+"/delta/stats", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stats status = %d", resp.StatusCode)
	}
	var stats Stats
	if err := json.Unmarshal(body, &stats); err != nil {
		t.Fatal(err)
	}
	return stats
}

func TestDeltaFlowAndRawPreservation(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, nil)

	raw1 := "{\n  \"model\": \"m\",\n  \"seed\": 1e2,\n  \"precise\": 12345678901234567890.5,\n" +
		"  \"escaped\": \"\\u0041\\/\",\n" +
		"  \"messages\": [ {\"role\":\"system\",\"content\":\"sys\"}, {\"role\":\"user\",\"content\":\"你好 😀\"} ],\n" +
		"  \"tools\": [ {\"type\":\"function\",\"function\":{\"name\":\"weather\",\"parameters\":{\"type\":\"object\"}}} ],\n" +
		"  \"stream\": false\n}"
	doc1, err := delta.ParseDocument([]byte(raw1))
	if err != nil {
		t.Fatal(err)
	}
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw1), map[string]string{
		"Content-Type": "application/json",
		"X-Test":       "keep",
		"Connection":   "X-Hop",
		"X-Hop":        "drop",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	ackPrefix := resp.Header.Get(delta.HeaderAckPrefix)
	ackTools := resp.Header.Get(delta.HeaderAckTools)
	rawMsgs1, _ := doc1.Get("messages")
	msgs1, _ := delta.SplitArray(rawMsgs1)
	chain1, _ := delta.PrefixChain(msgs1, "")
	if ackPrefix != chain1[len(chain1)-1] || !delta.ValidID(ackTools) {
		t.Fatalf("ack headers = %q %q", ackPrefix, ackTools)
	}
	rawTools1, _ := doc1.Get("tools")
	if want, _ := delta.ToolsHash(rawTools1); ackTools != want {
		t.Fatalf("ack tools = %s, want %s", ackTools, want)
	}

	recs := upstream.recorded()
	if len(recs) != 1 {
		t.Fatalf("upstream records = %d", len(recs))
	}
	rec := recs[0]
	if rec.Method != http.MethodPost || rec.EscapedPath != "/v1/chat/completions" {
		t.Fatalf("upstream = %s %s", rec.Method, rec.EscapedPath)
	}
	if string(rec.Body) != string(doc1.Bytes()) {
		t.Fatalf("upstream body changed:\n got %s\nwant %s", rec.Body, doc1.Bytes())
	}
	for _, token := range []string{"1e2", "12345678901234567890.5", `"\u0041\/"`, `{"role":"system","content":"sys"}`} {
		if !strings.Contains(string(rec.Body), token) {
			t.Fatalf("upstream body lost raw token %q: %s", token, rec.Body)
		}
	}
	if rec.Header.Get("Content-Type") != "application/json" ||
		rec.Header.Get("X-Test") != "keep" ||
		rec.Header.Get("X-Hop") != "" || rec.Header.Get("Connection") != "" ||
		rec.Header.Get("Content-Encoding") != "" ||
		rec.Header.Get(delta.HeaderPrefixID) != "" || rec.Header.Get(delta.HeaderToolsID) != "" {
		t.Fatalf("unexpected upstream headers: %v", rec.Header)
	}
	if rec.Header.Get("X-Forwarded-Host") == "" || rec.Header.Get("X-Forwarded-Proto") != "http" {
		t.Fatalf("forwarded headers missing: %v", rec.Header)
	}

	// Delta request: suffix message + cached tools.
	suffixRaw := `{ "role": "user", "content": "next", "n": 2 }`
	resp2, body2 := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[`+suffixRaw+`],"model":"m","seed": 1e2}`), map[string]string{
			delta.HeaderVersion:  delta.ProtocolVersion,
			delta.HeaderPrefixID: ackPrefix,
			delta.HeaderToolsID:  ackTools,
		})
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("delta status=%d body=%s", resp2.StatusCode, body2)
	}
	ackPrefix2 := resp2.Header.Get(delta.HeaderAckPrefix)
	wantChain2, _ := delta.PrefixChain([][]byte{[]byte(suffixRaw)}, ackPrefix)
	if ackPrefix2 != wantChain2[0] {
		t.Fatalf("delta ack = %s, want %s", ackPrefix2, wantChain2[0])
	}
	if resp2.Header.Get(delta.HeaderAckTools) != ackTools {
		t.Fatal("tools ack should carry over")
	}
	recs = upstream.recorded()
	if len(recs) != 2 {
		t.Fatalf("upstream records = %d", len(recs))
	}
	doc2, err := delta.ParseDocument(recs[1].Body)
	if err != nil {
		t.Fatal(err)
	}
	expandedMsgsRaw, _ := doc2.Get("messages")
	expandedMsgs, _ := delta.SplitArray(expandedMsgsRaw)
	if len(expandedMsgs) != 3 || string(expandedMsgs[2]) != suffixRaw {
		t.Fatalf("expanded messages = %v", toStrings(expandedMsgs))
	}
	if sec, _ := doc2.Get("seed"); string(sec) != "1e2" {
		t.Fatalf("other field not preserved: %s", sec)
	}
	restoredTools, _ := doc2.Get("tools")
	if string(restoredTools) != string(rawTools1) {
		t.Fatalf("tools not restored verbatim: %s", restoredTools)
	}

	// Prefix-only delta (messages omitted).
	resp3, body3 := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"model":"m"}`), map[string]string{delta.HeaderPrefixID: ackPrefix2})
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("prefix-only status=%d body=%s", resp3.StatusCode, body3)
	}
	if got := resp3.Header.Get(delta.HeaderAckPrefix); got != ackPrefix2 {
		t.Fatalf("prefix-only ack = %s, want %s", got, ackPrefix2)
	}
	doc3, _ := delta.ParseDocument(upstream.recorded()[2].Body)
	msgs3raw, _ := doc3.Get("messages")
	msgs3, _ := delta.SplitArray(msgs3raw)
	if len(msgs3) != 3 {
		t.Fatalf("prefix-only messages = %d", len(msgs3))
	}

	// Full request without messages must not be rewritten.
	resp4, body4 := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"model":"m","n": 7}`), nil)
	if resp4.StatusCode != http.StatusOK {
		t.Fatalf("no-messages status=%d body=%s", resp4.StatusCode, body4)
	}
	if resp4.Header.Get(delta.HeaderAckPrefix) != "" {
		t.Fatalf("unexpected ack prefix %q", resp4.Header.Get(delta.HeaderAckPrefix))
	}
	doc4, _ := delta.ParseDocument(upstream.recorded()[3].Body)
	if doc4.Has("messages") {
		t.Fatal("messages field injected")
	}
	if n, _ := doc4.Get("n"); string(n) != " 7" && string(n) != "7" {
		t.Fatalf("raw number changed: %q", n)
	}

	// Branch from an earlier prefix.
	branchRaw := `{"messages":[{"role":"assistant","content":"branch"}]}`
	resp5, body5 := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(branchRaw), map[string]string{delta.HeaderPrefixID: chain1[0]})
	if resp5.StatusCode != http.StatusOK {
		t.Fatalf("branch status=%d body=%s", resp5.StatusCode, body5)
	}
	doc5, _ := delta.ParseDocument(upstream.recorded()[4].Body)
	msgs5raw, _ := doc5.Get("messages")
	msgs5, _ := delta.SplitArray(msgs5raw)
	if len(msgs5) != 2 || !strings.Contains(string(msgs5[1]), "branch") {
		t.Fatalf("branch messages = %v", toStrings(msgs5))
	}

	stats := fetchStats(t, front.URL)
	if stats.Metrics.Requests != 5 || stats.Metrics.DeltaHits != 3 || stats.Metrics.ToolsHits != 1 {
		t.Fatalf("metrics = %+v", stats.Metrics)
	}
	if stats.Metrics.WireSavedPct <= 0 || stats.MessageCache.Entries == 0 || stats.ToolsCache.Entries != 1 {
		t.Fatalf("stats = %+v", stats)
	}
	if stats.MessageCache.Bytes <= 0 || stats.ToolsCache.Bytes <= 0 {
		t.Fatalf("cache accounting empty: %+v", stats)
	}
}

func toStrings(in [][]byte) []string {
	out := make([]string, len(in))
	for i, b := range in {
		out[i] = string(b)
	}
	return out
}

func TestMessagesAndToolsEdgeCases(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, nil)

	// Non-array messages -> 400.
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":"oops"}`), nil)
	if p := requireProblem(t, resp, body, http.StatusBadRequest); !strings.Contains(p.Detail, "messages") {
		t.Fatalf("problem detail = %q", p.Detail)
	}
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(`[1]`), nil)
	requireProblem(t, resp, body, http.StatusBadRequest)

	// Seed prefix and tools.
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"seed"}],"tools":[{"name":"t"}]}`), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("seed failed")
	}
	prefix := resp.Header.Get(delta.HeaderAckPrefix)
	toolsID := resp.Header.Get(delta.HeaderAckTools)

	// tools: null with a tools id must not restore cached tools nor ack the id.
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[],"tools":null}`), map[string]string{
			delta.HeaderPrefixID: prefix,
			delta.HeaderToolsID:  toolsID,
		})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("tools null status=%d body=%s", resp.StatusCode, body)
	}
	if got := resp.Header.Get(delta.HeaderAckTools); got != "" {
		t.Fatalf("tools null ack = %q, want empty", got)
	}
	doc, _ := delta.ParseDocument(upstream.recorded()[1].Body)
	toolsRaw, _ := doc.Get("tools")
	if !delta.IsNull(toolsRaw) {
		t.Fatalf("tools null not preserved: %q", toolsRaw)
	}

	// Invalid IDs are rejected.
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[]}`), map[string]string{delta.HeaderPrefixID: "not-a-valid-id"})
	requireProblem(t, resp, body, http.StatusBadRequest)
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[]}`), map[string]string{delta.HeaderToolsID: strings.Repeat("A", 64)})
	requireProblem(t, resp, body, http.StatusBadRequest)

	// Protocol version mismatch fails fast.
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[]}`), map[string]string{delta.HeaderVersion: "3"})
	if p := requireProblem(t, resp, body, http.StatusBadRequest); !strings.Contains(p.Detail, "version") {
		t.Fatalf("problem detail = %q", p.Detail)
	}
}

func TestDeltaMisses(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, nil)

	unknown := strings.Repeat("0", 64)
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"x"}]}`),
		map[string]string{delta.HeaderPrefixID: unknown})
	if resp.StatusCode != http.StatusConflict || resp.Header.Get(delta.HeaderMiss) != "prefix" {
		t.Fatalf("status=%d miss=%q body=%s", resp.StatusCode, resp.Header.Get(delta.HeaderMiss), body)
	}
	requireProblemBody(t, body, http.StatusConflict)

	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"seed"}],"tools":[{"name":"t"}]}`), nil)
	prefix := resp.Header.Get(delta.HeaderAckPrefix)

	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"y"}]}`),
		map[string]string{delta.HeaderPrefixID: prefix, delta.HeaderToolsID: unknown})
	if resp.StatusCode != http.StatusConflict || resp.Header.Get(delta.HeaderMiss) != "tools" {
		t.Fatalf("tools miss = %d %q", resp.StatusCode, resp.Header.Get(delta.HeaderMiss))
	}
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[]}`),
		map[string]string{
			delta.HeaderPrefixID: strings.Repeat("1", 64),
			delta.HeaderToolsID:  strings.Repeat("2", 64),
		})
	if resp.StatusCode != http.StatusConflict || resp.Header.Get(delta.HeaderMiss) != "prefix,tools" {
		t.Fatalf("combined miss = %d %q", resp.StatusCode, resp.Header.Get(delta.HeaderMiss))
	}
	if got := len(upstream.recorded()); got != 1 {
		t.Fatalf("upstream calls = %d, want 1", got)
	}
	if stats := fetchStats(t, front.URL); stats.Metrics.DeltaMisses != 3 {
		t.Fatalf("delta_misses = %d", stats.Metrics.DeltaMisses)
	}
}

func requireProblemBody(t *testing.T, body []byte, status int) {
	t.Helper()
	var p problem
	if err := json.Unmarshal(body, &p); err != nil || p.Status != status {
		t.Fatalf("invalid problem body %s: %v", body, err)
	}
}

func TestCompressedBodiesAndLimits(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, func(c *Config) {
		c.MaxRequestBytes = 512
	})

	raw := []byte(`{"messages":[{"role":"user","content":"compressed 你好"}]}`)
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write(raw)
	zw.Close()
	zt, enc, err := delta.Compress(raw, 3)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		encoding string
		body     []byte
	}{
		{"gzip", "gzip", gz.Bytes()},
		{"zstd", enc, zt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", tc.body,
				map[string]string{"Content-Encoding": tc.encoding})
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status=%d body=%s", resp.StatusCode, body)
			}
			recs := upstream.recorded()
			last := recs[len(recs)-1]
			if string(last.Body) != string(raw) {
				t.Fatalf("expanded body = %s", last.Body)
			}
			if last.Header.Get("Content-Encoding") != "" {
				t.Fatal("Content-Encoding leaked upstream")
			}
		})
	}

	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte("garbage"),
		map[string]string{"Content-Encoding": "zstd"})
	requireProblem(t, resp, body, http.StatusBadRequest)
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", raw,
		map[string]string{"Content-Encoding": "br"})
	requireProblem(t, resp, body, http.StatusUnsupportedMediaType)
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte("{bad"), nil)
	requireProblem(t, resp, body, http.StatusBadRequest)

	big := []byte(`{"messages":[{"role":"user","content":"` + strings.Repeat("a", 1024) + `"}]}`)
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", big, nil)
	requireProblem(t, resp, body, http.StatusRequestEntityTooLarge)
	wire, enc2, _ := delta.Compress(big, 3)
	if len(wire) >= 512 {
		t.Fatalf("test setup: wire size %d", len(wire))
	}
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", wire,
		map[string]string{"Content-Encoding": enc2})
	requireProblem(t, resp, body, http.StatusRequestEntityTooLarge)

}

func TestDeepNestingRejected(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, nil)
	deep := []byte(`{"messages":` + strings.Repeat("[", delta.MaxNestingDepth+2) + strings.Repeat("]", delta.MaxNestingDepth+2) + `}`)
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", deep, nil)
	requireProblem(t, resp, body, http.StatusBadRequest)
	if got := len(upstream.recorded()); got != 0 {
		t.Fatalf("upstream called: %d", got)
	}
}

func TestReconstructedBodyLimit(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, func(c *Config) {
		c.MaxRequestBytes = 512
	})
	msg := `{"role":"user","content":"` + strings.Repeat("x", 240) + `"}`
	full := `{"messages":[` + msg + `]}`
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(full), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("full status=%d body=%s", resp.StatusCode, body)
	}
	prefix := resp.Header.Get(delta.HeaderAckPrefix)
	if prefix == "" {
		t.Fatal("full request should be cached")
	}
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[`+msg+`]}`), map[string]string{delta.HeaderPrefixID: prefix})
	requireProblem(t, resp, body, http.StatusRequestEntityTooLarge)
	if got := len(upstream.recorded()); got != 1 {
		t.Fatalf("upstream calls = %d, want 1", got)
	}
}

func TestOversizedCacheEntriesDoNotAck(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, func(c *Config) {
		c.MaxRequestBytes = 4096
		c.MessageCacheBytes = 256
		c.ToolsCacheBytes = 512
	})
	longContent := strings.Repeat("a", 300)
	tools := `[{"type":"function","function":{"name":"f","description":"` + strings.Repeat("b", 600) + `"}}]`
	body := `{"messages":[{"role":"user","content":"` + longContent + `"}],"tools":` + tools + `}`
	if len(body) > 4096 {
		t.Fatalf("test setup: body size %d", len(body))
	}
	resp, data := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(body), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.StatusCode, data)
	}
	if resp.Header.Get(delta.HeaderAckPrefix) != "" {
		t.Fatalf("prefix should not be acked when cache rejects it: %q", resp.Header.Get(delta.HeaderAckPrefix))
	}
	if resp.Header.Get(delta.HeaderAckTools) != "" {
		t.Fatalf("tools should not be acked when cache rejects them: %q", resp.Header.Get(delta.HeaderAckTools))
	}
	stats := fetchStats(t, front.URL)
	if stats.MessageCache.Entries != 0 || stats.ToolsCache.Entries != 0 {
		t.Fatalf("caches should be empty: %+v", stats)
	}
	if got := string(upstream.recorded()[0].Body); !strings.Contains(got, longContent) || !strings.Contains(got, "bbbb") {
		t.Fatalf("upstream did not receive full payload: %s", got)
	}
}

func TestPassthrough(t *testing.T) {
	upstream := &testUpstream{}
	upstream.respond = func(w http.ResponseWriter, rec recordedRequest) {
		switch rec.EscapedPath {
		case "/v1/gzip":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Encoding", "gzip")
			var buf bytes.Buffer
			zw := gzip.NewWriter(&buf)
			zw.Write([]byte("compressed response source"))
			zw.Close()
			w.Write(buf.Bytes())
		case "/redirect":
			w.Header().Set("Location", "/target")
			w.WriteHeader(http.StatusFound)
		case "/with-delta":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(delta.HeaderAckPrefix, "spoof")
			w.Header().Set(delta.HeaderMiss, "spoof")
			w.Header().Set("X-Delta-Custom", "spoof")
			io.WriteString(w, `{"ok":true}`)
		default:
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Upstream", "yes")
			payload := map[string]any{
				"method": rec.Method, "path": rec.Path, "escaped": rec.EscapedPath,
				"query": rec.RawQuery, "body": string(rec.Body),
				"encoding": rec.Header.Get("Content-Encoding"),
				"host":     rec.Host,
			}
			json.NewEncoder(w).Encode(payload)
		}
	}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, nil)

	// GET with query, hop-by-hop and delta headers stripped, forwarded headers added.
	resp, body := doRequest(t, http.MethodGet, front.URL+"/v1/models?limit=2", nil, map[string]string{
		"X-Test":             "keep",
		"Connection":         "X-Hop",
		"X-Hop":              "drop",
		delta.HeaderPrefixID: strings.Repeat("0", 64),
		delta.HeaderToolsID:  strings.Repeat("1", 64),
	})
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Upstream") != "yes" {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	last := upstream.recorded()[len(upstream.recorded())-1]
	if last.Method != http.MethodGet || last.Path != "/v1/models" || last.RawQuery != "limit=2" ||
		last.Header.Get("X-Test") != "keep" || last.Header.Get("X-Hop") != "" ||
		last.Header.Get(delta.HeaderPrefixID) != "" || last.Header.Get("X-Forwarded-For") == "" {
		t.Fatalf("unexpected upstream request: %+v", last)
	}
	if last.Host != strings.TrimPrefix(up.URL, "http://") {
		t.Fatalf("upstream Host = %q, want %q", last.Host, strings.TrimPrefix(up.URL, "http://"))
	}

	// Percent-encoded spaces are preserved; encoded slashes and dot segments are rejected.
	resp, body = doRequest(t, http.MethodGet, front.URL+"/v1/items/a%20b?x=1", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("escaped path status=%d body=%s", resp.StatusCode, body)
	}
	last = upstream.recorded()[len(upstream.recorded())-1]
	if last.EscapedPath != "/v1/items/a%20b" || last.RawQuery != "x=1" {
		t.Fatalf("escaped path = %q query=%q", last.EscapedPath, last.RawQuery)
	}
	resp, body = doRequest(t, http.MethodGet, front.URL+"/v1/items/a%2Fb", nil, nil)
	requireProblem(t, resp, body, http.StatusBadRequest)
	resp, body = doRequest(t, http.MethodGet, front.URL+"/a/../b", nil, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("dot segment status=%d body=%s", resp.StatusCode, body)
	}

	// Compressed request body is forwarded untouched (transparent passthrough).
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write([]byte("hello passthrough 你好"))
	zw.Close()
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/echo?q=1", gz.Bytes(),
		map[string]string{"Content-Type": "text/plain", "Content-Encoding": "gzip"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("gzip passthrough status=%d", resp.StatusCode)
	}
	last = upstream.recorded()[len(upstream.recorded())-1]
	if !bytes.Equal(last.Body, gz.Bytes()) || last.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("compressed passthrough altered: len=%d enc=%q", len(last.Body), last.Header.Get("Content-Encoding"))
	}

	// Upstream response Content-Encoding and body are preserved.
	resp, rawGz := doRequest(t, http.MethodPost, front.URL+"/v1/gzip", []byte("src"), nil)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("gzip response header=%q status=%d", resp.Header.Get("Content-Encoding"), resp.StatusCode)
	}
	zr, err := gzip.NewReader(bytes.NewReader(rawGz))
	if err != nil {
		t.Fatalf("response was decoded mid-stream: %v", err)
	}
	decoded, _ := io.ReadAll(zr)
	if string(decoded) != "compressed response source" {
		t.Fatalf("decoded response = %q", decoded)
	}

	// Redirects are returned, not followed by the proxy.
	noRedirect := &http.Client{Transport: testClient.Transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	rreq, _ := http.NewRequest(http.MethodGet, front.URL+"/redirect", nil)
	respR, err := noRedirect.Do(rreq)
	if err != nil {
		t.Fatal(err)
	}
	respR.Body.Close()
	if respR.StatusCode != http.StatusFound || respR.Header.Get("Location") != "/target" {
		t.Fatalf("redirect status=%d location=%q", respR.StatusCode, respR.Header.Get("Location"))
	}
	if got := len(upstream.recorded()); got != 5 {
		t.Fatalf("upstream calls after redirect = %d, want 5", got)
	}

	// Upstream protocol headers are stripped from passthrough responses.
	resp, _ = doRequest(t, http.MethodGet, front.URL+"/with-delta", nil, nil)
	for _, h := range []string{delta.HeaderAckPrefix, delta.HeaderMiss, "X-Delta-Custom"} {
		if resp.Header.Get(h) != "" {
			t.Fatalf("upstream header %s leaked: %v", h, resp.Header)
		}
	}
}

func TestStreamingFlush(t *testing.T) {
	upstream := &testUpstream{}
	upstream.respond = func(w http.ResponseWriter, rec recordedRequest) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl := w.(http.Flusher)
		io.WriteString(w, "data: one\n\n")
		fl.Flush()
		time.Sleep(300 * time.Millisecond)
		io.WriteString(w, "data: two\n\n")
		fl.Flush()
	}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, nil)

	checkStream := func(name, method, url string, body io.Reader) {
		t.Helper()
		start := time.Now()
		req, _ := http.NewRequest(method, url, body)
		req.Header.Set("Content-Type", "application/json")
		resp, err := testClient.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		defer resp.Body.Close()
		reader := bufio.NewReader(resp.Body)
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if line != "data: one\n" {
			t.Fatalf("%s: first line = %q", name, line)
		}
		if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
			t.Fatalf("%s: first chunk delayed %v", name, elapsed)
		}
		rest, _ := io.ReadAll(reader)
		if string(rest) != "\ndata: two\n\n" {
			t.Fatalf("%s: rest = %q", name, rest)
		}
	}
	checkStream("delta", http.MethodPost, front.URL+"/v1/chat/completions",
		strings.NewReader(`{"messages":[{"role":"user","content":"x"}]}`))
	checkStream("passthrough", http.MethodGet, front.URL+"/stream", nil)
}

func TestControlEndpoints(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, nil)

	resp, body := doRequest(t, http.MethodGet, front.URL+"/healthz", nil, nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"ok"`) {
		t.Fatalf("healthz status=%d body=%s", resp.StatusCode, body)
	}
	resp, body = doRequest(t, http.MethodPost, front.URL+"/healthz", nil, nil)
	if p := requireProblem(t, resp, body, http.StatusMethodNotAllowed); resp.Header.Get("Allow") != "GET, HEAD" {
		t.Fatalf("allow = %q detail=%q", resp.Header.Get("Allow"), p.Detail)
	}
	resp, body = doRequest(t, http.MethodGet, front.URL+"/v1/chat/completions", nil, nil)
	if p := requireProblem(t, resp, body, http.StatusMethodNotAllowed); resp.Header.Get("Allow") != "POST" {
		t.Fatalf("allow = %q detail=%q", resp.Header.Get("Allow"), p.Detail)
	}
	resp, body = doRequest(t, http.MethodGet, front.URL+"/delta/flush", nil, nil)
	requireProblem(t, resp, body, http.StatusMethodNotAllowed)
	resp, body = doRequest(t, http.MethodPost, front.URL+"/delta/stats", nil, nil)
	requireProblem(t, resp, body, http.StatusMethodNotAllowed)
	resp, body = doRequest(t, http.MethodGet, front.URL+"/delta/unknown", nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound)

	// Seed, flush, confirm cache cleared and counters preserved.
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"seed"}]}`), nil)
	prefix := resp.Header.Get(delta.HeaderAckPrefix)
	before := fetchStats(t, front.URL)
	resp, body = doRequest(t, http.MethodPost, front.URL+"/delta/flush", nil, nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "flushed") {
		t.Fatalf("flush status=%d body=%s", resp.StatusCode, body)
	}
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[]}`), map[string]string{delta.HeaderPrefixID: prefix})
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("after flush status=%d", resp.StatusCode)
	}
	after := fetchStats(t, front.URL)
	if after.MessageCache.Entries != 0 || after.ToolsCache.Entries != 0 {
		t.Fatalf("cache not cleared: %+v", after)
	}
	if after.Metrics.Requests != before.Metrics.Requests+1 {
		t.Fatalf("requests = %d, want %d", after.Metrics.Requests, before.Metrics.Requests+1)
	}
}

func TestConcurrentRequests(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, nil)

	const n = 32
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body := fmt.Sprintf(`{"messages":[{"role":"user","content":"msg-%d"}],"tools":[{"n":%d}]}`, i, i)
			req, err := http.NewRequest(http.MethodPost, front.URL+"/v1/chat/completions", strings.NewReader(body))
			if err != nil {
				errs <- err
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := testClient.Do(req)
			if err != nil {
				errs <- err
				return
			}
			defer resp.Body.Close()
			io.Copy(io.Discard, resp.Body)
			if resp.StatusCode != http.StatusOK || !delta.ValidID(resp.Header.Get(delta.HeaderAckPrefix)) {
				errs <- fmt.Errorf("request %d: status=%d ack=%q", i, resp.StatusCode, resp.Header.Get(delta.HeaderAckPrefix))
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	stats := fetchStats(t, front.URL)
	if stats.Metrics.Requests != n || stats.MessageCache.Entries != n || stats.ToolsCache.Entries != n {
		t.Fatalf("stats = %+v", stats)
	}
}

type errorTransport struct{}

func (errorTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("upstream unavailable")
}

func TestUpstreamFailure(t *testing.T) {
	_, front := newTestServer(t, "http://upstream.invalid", func(c *Config) {
		c.Transport = errorTransport{}
	})
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"x"}]}`), nil)
	if p := requireProblem(t, resp, body, http.StatusBadGateway); !strings.Contains(p.Detail, "upstream") {
		t.Fatalf("detail = %q", p.Detail)
	}
	resp, body = doRequest(t, http.MethodGet, front.URL+"/v1/models", nil, nil)
	requireProblem(t, resp, body, http.StatusBadGateway)
}

func TestCustomEndpointAndUpstreamBasePath(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL+"/base", func(c *Config) {
		c.Endpoint = "/custom/chat"
	})
	resp, body := doRequest(t, http.MethodPost, front.URL+"/custom/chat?x=1",
		[]byte(`{"messages":[{"role":"user","content":"x"}]}`), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	recs := upstream.recorded()
	if recs[0].EscapedPath != "/base/custom/chat" || recs[0].RawQuery != "x=1" {
		t.Fatalf("upstream request = %s?%s", recs[0].EscapedPath, recs[0].RawQuery)
	}
	resp, _ = doRequest(t, http.MethodGet, front.URL+"/other", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("passthrough status=%d", resp.StatusCode)
	}
	recs = upstream.recorded()
	if recs[1].EscapedPath != "/base/other" {
		t.Fatalf("passthrough path = %s", recs[1].EscapedPath)
	}
}

func TestConfigDefaultsAndValidation(t *testing.T) {
	bad := []Config{
		{},
		{Upstream: "not a url"},
		{Upstream: "ftp://example.com"},
		{Upstream: "http://example.com/?token=x"},
		{Upstream: "http://example.com/?"},
		{Upstream: "http://example.com/#frag"},
		{Upstream: "http://example.com", Endpoint: "no-slash"},
		{Upstream: "http://example.com", Endpoint: "/"},
		{Upstream: "http://example.com", Endpoint: "/healthz"},
		{Upstream: "http://example.com", Endpoint: "/delta/stats"},
		{Upstream: "http://example.com", Endpoint: "/delta/custom"},
		{Upstream: "http://example.com", Endpoint: "/v1/chat?x=1"},
		{Upstream: "http://example.com", MaxRequestBytes: -1},
		{Upstream: "http://example.com", MaxRequestBytes: 1 << 62},
		{Upstream: "http://example.com", MaxMessages: -1},
		{Upstream: "http://example.com", MaxJSONNodes: -1},
		{Upstream: "http://example.com", MessageCacheBytes: -1},
		{Upstream: "http://example.com", ToolsCacheBytes: -1},
		{Upstream: "http://example.com", CacheTTL: -1},
		{Upstream: "http://example.com", UpstreamResponseHeaderTimeout: -1},
	}
	for i, cfg := range bad {
		if _, err := New(cfg); err == nil {
			t.Errorf("case %d: expected error for %+v", i, cfg)
		}
	}
	srv, err := New(Config{Upstream: "http://user:secret@example.com/", Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if srv.cfg.Endpoint != defaultEndpoint || srv.cfg.MaxRequestBytes != defaultMaxRequestBytes ||
		srv.cfg.MaxMessages != defaultMaxMessages || srv.cfg.MaxJSONNodes != defaultMaxJSONNodes ||
		srv.cfg.MessageCacheBytes != defaultMessageCacheScale*defaultMaxRequestBytes ||
		srv.cfg.ToolsCacheBytes != defaultToolsCacheScale*defaultMaxRequestBytes ||
		srv.cfg.CacheTTL != 0 || srv.cfg.UpstreamResponseHeaderTimeout != 0 {
		t.Fatalf("defaults not applied: %+v", srv.cfg)
	}
	if got := srv.Stats().Upstream; got != "http://example.com/" {
		t.Fatalf("upstream not sanitized: %q", got)
	}

	srv2, err := New(Config{Upstream: "http://example.com", MaxRequestBytes: 1 << 20, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if srv2.cfg.MessageCacheBytes != 4<<20 || srv2.cfg.ToolsCacheBytes != 2<<20 {
		t.Fatalf("derived cache defaults: %+v", srv2.cfg)
	}
}

func TestBasicAuthAndForwardedHeaders(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	withAuth := strings.Replace(up.URL, "http://", "http://user:pass@", 1)
	_, front := newTestServer(t, withAuth, nil)

	_, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"x"}]}`), map[string]string{
			"X-Forwarded-Host":  "caller.example",
			"X-Forwarded-Proto": "https",
			"X-Forwarded-For":   "203.0.113.1",
		})
	if len(body) == 0 {
		t.Fatal("empty response")
	}
	rec := upstream.recorded()[0]
	if got := rec.Header.Get("Authorization"); got != "Basic dXNlcjpwYXNz" {
		t.Fatalf("Authorization = %q", got)
	}
	// By default, untrusted incoming X-Forwarded-* values are not preserved.
	if rec.Header.Get("X-Forwarded-Host") == "caller.example" ||
		rec.Header.Get("X-Forwarded-Proto") == "https" ||
		strings.Contains(rec.Header.Get("X-Forwarded-For"), "203.0.113.1") {
		t.Fatalf("untrusted forwarded headers preserved: %v", rec.Header)
	}

	// Caller-supplied Authorization takes precedence over URL userinfo.
	_, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"x"}]}`), map[string]string{
			"Authorization": "Bearer caller-token",
		})
	rec = upstream.recorded()[1]
	if got := rec.Header.Get("Authorization"); got != "Bearer caller-token" {
		t.Fatalf("caller Authorization overwritten: %q", got)
	}

	// Behind a trusted proxy, forwarded chains may be preserved explicitly.
	_, trusted := newTestServer(t, withAuth, func(c *Config) {
		c.TrustForwardedHeaders = true
	})
	_, _ = doRequest(t, http.MethodPost, trusted.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"x"}]}`), map[string]string{
			"X-Forwarded-Host":  "caller.example",
			"X-Forwarded-Proto": "https",
			"X-Forwarded-For":   "203.0.113.1",
		})
	rec = upstream.recorded()[2]
	if rec.Header.Get("X-Forwarded-Host") != "caller.example" ||
		rec.Header.Get("X-Forwarded-Proto") != "https" ||
		!strings.HasPrefix(rec.Header.Get("X-Forwarded-For"), "203.0.113.1, ") {
		t.Fatalf("trusted forwarded headers = %v", rec.Header)
	}
}

func TestTransferEncodingAndTrailerCleared(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, nil)

	req, err := http.NewRequest(http.MethodPost, front.URL+"/v1/chat/completions",
		strings.NewReader(`{"messages":[{"role":"user","content":"chunked"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = -1
	req.Trailer = http.Header{"X-Checksum": {"stale-trailer"}}
	resp, err := testClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	rec := upstream.recorded()[0]
	if len(rec.TransferEncoding) != 0 || len(rec.Trailer) != 0 || rec.Header.Get("X-Checksum") != "" {
		t.Fatalf("stale transfer framing forwarded: te=%v trailer=%v header=%q", rec.TransferEncoding, rec.Trailer, rec.Header.Get("X-Checksum"))
	}
	if rec.ContentLength <= 0 {
		t.Fatalf("upstream ContentLength = %d", rec.ContentLength)
	}
}

func TestCustomTransportNilResponseFields(t *testing.T) {
	transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("ok")),
		}, nil
	})
	_, front := newTestServer(t, "http://upstream.invalid", func(c *Config) {
		c.Transport = transport
	})
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"x"}]}`), nil)
	if resp.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("status=%d body=%q", resp.StatusCode, body)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestMaxMessagesNodesAndMultimodal(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, func(c *Config) {
		c.MaxMessages = 3
		c.MaxJSONNodes = 20000
	})

	imageData := "data:image/png;base64," + strings.Repeat("QUJDRA==", 2048)
	msg1 := `{"role":"user","content":[{"type":"text","text":"what is this?"},{"type":"image_url","image_url":{"url":"` + imageData + `"}}]}`
	msg2 := `{"role":"assistant","content":"a cat"}`
	msg3 := `{"role":"user","content":"more detail"}`
	full := `{"model":"vision","messages":[` + msg1 + `,` + msg2 + `]}`

	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(full), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("multimodal full status=%d body=%s", resp.StatusCode, body)
	}
	prefix := resp.Header.Get(delta.HeaderAckPrefix)
	if !delta.ValidID(prefix) {
		t.Fatalf("multimodal ack = %q", prefix)
	}
	rec := upstream.recorded()[0]
	if !strings.Contains(string(rec.Body), imageData) {
		t.Fatal("image data URL was not preserved verbatim")
	}

	// Delta turn that references the cached image-bearing message.
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"model":"vision","messages":[`+msg3+`]}`), map[string]string{delta.HeaderPrefixID: prefix})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("multimodal delta status=%d body=%s", resp.StatusCode, body)
	}
	expanded := upstream.recorded()[1].Body
	if !strings.Contains(string(expanded), imageData) || !strings.Contains(string(expanded), "more detail") {
		t.Fatal("expanded multimodal request missing image or new message")
	}

	// Exceeding MaxMessages returns 413.
	tooMany := `{"messages":[{"role":"user","content":"a"},{"role":"user","content":"b"},{"role":"user","content":"c"},{"role":"user","content":"d"}]}`
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(tooMany), nil)
	requireProblem(t, resp, body, http.StatusRequestEntityTooLarge)

	// Exceeding MaxJSONNodes returns 413.
	_, smallFront := newTestServer(t, up.URL, func(c *Config) { c.MaxJSONNodes = 5 })
	resp, body = doRequest(t, http.MethodPost, smallFront.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"a"}],"extra":{"k":[1,2,3]}}`), nil)
	requireProblem(t, resp, body, http.StatusRequestEntityTooLarge)
}

func TestDeltaNamespaceRootRejected(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, nil)
	resp, body := doRequest(t, http.MethodGet, front.URL+"/delta", nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound)
	if got := len(upstream.recorded()); got != 0 {
		t.Fatalf("upstream called: %d", got)
	}
}

func TestUpgradePassthrough(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			return
		}
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: testproto\r\n\r\n")
		_ = rw.Flush()
		buf := make([]byte, 4)
		if _, err := io.ReadFull(rw, buf); err == nil {
			_, _ = conn.Write(buf)
		}
	}))
	defer upstream.Close()
	_, front := newTestServer(t, upstream.URL, nil)

	host := strings.TrimPrefix(front.URL, "http://")
	conn, err := net.Dial("tcp", host)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprintf(conn, "GET /upgrade HTTP/1.1\r\nHost: %s\r\nConnection: Upgrade\r\nUpgrade: testproto\r\n\r\n", host)
	br := bufio.NewReader(conn)
	status, err := br.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(status, "101") {
		t.Fatalf("status = %q", status)
	}
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if line == "\r\n" {
			break
		}
	}
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	echo := make([]byte, 4)
	if _, err := io.ReadFull(br, echo); err != nil {
		t.Fatal(err)
	}
	if string(echo) != "ping" {
		t.Fatalf("echo = %q", echo)
	}
}

func TestConcurrentSamePrefix(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, nil)

	seed := `{"messages":[{"role":"user","content":"seed"}],"tools":[{"name":"t"}]}`
	resp, _ := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(seed), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("seed failed")
	}
	prefix := resp.Header.Get(delta.HeaderAckPrefix)
	toolsID := resp.Header.Get(delta.HeaderAckTools)

	const n = 16
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body := fmt.Sprintf(`{"messages":[{"role":"user","content":"q-%d"}]}`, i)
			req, err := http.NewRequest(http.MethodPost, front.URL+"/v1/chat/completions", strings.NewReader(body))
			if err != nil {
				errs <- err
				return
			}
			req.Header.Set(delta.HeaderPrefixID, prefix)
			req.Header.Set(delta.HeaderToolsID, toolsID)
			r, err := testClient.Do(req)
			if err != nil {
				errs <- err
				return
			}
			defer r.Body.Close()
			io.Copy(io.Discard, r.Body)
			if r.StatusCode != http.StatusOK {
				errs <- fmt.Errorf("request %d status=%d", i, r.StatusCode)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	stats := fetchStats(t, front.URL)
	if stats.Metrics.Requests != n+1 || stats.Metrics.DeltaHits != n || stats.Metrics.ToolsHits != n {
		t.Fatalf("metrics = %+v", stats.Metrics)
	}
}

func TestUpstreamConnectionReuse(t *testing.T) {
	upstream := &testUpstream{}
	up := httptest.NewServer(upstream)
	defer up.Close()
	_, front := newTestServer(t, up.URL, nil)
	for i := 0; i < 3; i++ {
		resp, _ := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
			[]byte(`{"messages":[{"role":"user","content":"keepalive"}]}`), nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d", resp.StatusCode)
		}
	}
	recs := upstream.recorded()
	if len(recs) != 3 {
		t.Fatalf("records = %d", len(recs))
	}
	for i := 1; i < len(recs); i++ {
		if recs[i].RemoteAddr != recs[0].RemoteAddr {
			t.Fatalf("upstream connection not reused: %q vs %q", recs[0].RemoteAddr, recs[i].RemoteAddr)
		}
	}
}

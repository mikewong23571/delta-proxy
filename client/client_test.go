package client

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mikewong23571/delta-proxy/delta"
	"github.com/mikewong23571/delta-proxy/server"
)

type sidecarCall struct {
	Method      string
	Path        string
	EscapedPath string
	RawQuery    string
	Host        string
	RemoteAddr  string
	Header      http.Header
	Encoding    string
	RawBody     []byte
	Body        string
	DecodeErr   string
}

type planResponse struct {
	status      int
	headers     map[string]string
	body        string
	chunks      []string
	chunkDelay  time.Duration
	suppressAck bool
}

type testSidecar struct {
	mu       sync.Mutex
	calls    []sidecarCall
	plan     []planResponse
	chatPath string
}

func (s *testSidecar) push(item ...planResponse) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.plan = append(s.plan, item...)
}

func (s *testSidecar) recorded() []sidecarCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]sidecarCall, len(s.calls))
	copy(out, s.calls)
	return out
}

func autoAck(r *http.Request, decoded []byte) (string, string) {
	doc, err := delta.ParseDocument(decoded)
	if err != nil {
		return "", ""
	}
	prefixID := r.Header.Get(delta.HeaderPrefixID)
	toolsID := r.Header.Get(delta.HeaderToolsID)
	ackPrefix := ""
	if doc.Has("messages") {
		rawMsgs, _ := doc.Get("messages")
		if msgs, err := delta.SplitArray(rawMsgs); err == nil {
			if prefixID != "" {
				if len(msgs) == 0 {
					ackPrefix = prefixID
				} else if chain, err := delta.PrefixChain(msgs, prefixID); err == nil {
					ackPrefix = chain[len(chain)-1]
				}
			} else if len(msgs) > 0 {
				if chain, err := delta.PrefixChain(msgs, ""); err == nil {
					ackPrefix = chain[len(chain)-1]
				}
			}
		}
	} else if prefixID != "" {
		ackPrefix = prefixID
	}
	ackTools := ""
	if doc.Has("tools") {
		rawTools, _ := doc.Get("tools")
		if !delta.IsNull(rawTools) {
			if h, err := delta.ToolsHash(rawTools); err == nil {
				ackTools = h
			}
		}
	} else if toolsID != "" {
		ackTools = toolsID
	}
	return ackPrefix, ackTools
}

func (s *testSidecar) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	encoding := r.Header.Get("Content-Encoding")
	call := sidecarCall{
		Method:      r.Method,
		Path:        r.URL.Path,
		EscapedPath: r.URL.EscapedPath(),
		RawQuery:    r.URL.RawQuery,
		Host:        r.Host,
		RemoteAddr:  r.RemoteAddr,
		Header:      r.Header.Clone(),
		Encoding:    encoding,
		RawBody:     raw,
	}
	decoded, derr := delta.Decompress(raw, encoding, 0)
	if derr == nil {
		call.Body = string(decoded)
	} else {
		call.DecodeErr = derr.Error()
	}

	chatPath := s.chatPath
	if chatPath == "" {
		chatPath = "/v1/chat/completions"
	}
	if r.URL.Path != chatPath {
		s.mu.Lock()
		s.calls = append(s.calls, call)
		s.mu.Unlock()
		if r.URL.Path == "/redirect" {
			w.Header().Set("Location", "/target")
			w.WriteHeader(http.StatusFound)
			return
		}
		if strings.Contains(r.URL.RawQuery, "sse=1") {
			s.writeSSE(w, planResponse{
				headers:    deltaHeaderMap(delta.HeaderAckPrefix, "spoof"),
				chunks:     []string{"data: p1\n\n", "data: p2\n\n"},
				chunkDelay: 10 * time.Millisecond,
			})
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		w.Header().Set("X-Upstream", "yes")
		w.Header().Set(delta.HeaderAckPrefix, "spoof")
		w.Header().Set(delta.HeaderAckTools, "spoof")
		w.Header().Set(delta.HeaderMiss, "spoof")
		w.Header().Set("X-Delta-Custom", "spoof")
		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, "passthrough-ok:%s:%s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		return
	}

	s.mu.Lock()
	s.calls = append(s.calls, call)
	item := planResponse{status: http.StatusOK, body: `{"ok":true}`}
	if len(s.plan) > 0 {
		item = s.plan[0]
		s.plan = s.plan[1:]
	}
	s.mu.Unlock()

	if item.status == 0 {
		item.status = http.StatusOK
	}
	headers := make(map[string]string, len(item.headers)+2)
	for k, v := range item.headers {
		headers[k] = v
	}
	if !item.suppressAck && item.status < http.StatusBadRequest && derr == nil {
		ackPrefix, ackTools := autoAck(r, decoded)
		if ackPrefix != "" {
			if _, ok := headers[delta.HeaderAckPrefix]; !ok {
				headers[delta.HeaderAckPrefix] = ackPrefix
			}
		}
		if ackTools != "" {
			if _, ok := headers[delta.HeaderAckTools]; !ok {
				headers[delta.HeaderAckTools] = ackTools
			}
		}
	}
	item.headers = headers
	if item.chunks != nil {
		s.writeSSE(w, item)
		return
	}
	if item.body == "" {
		item.body = `{"ok":true}`
	}
	for k, v := range item.headers {
		w.Header().Set(k, v)
	}
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(item.status)
	io.WriteString(w, item.body)
}

func deltaHeaderMap(k, v string) map[string]string {
	return map[string]string{k: v}
}

func (s *testSidecar) writeSSE(w http.ResponseWriter, item planResponse) {
	if item.status == 0 {
		item.status = http.StatusOK
	}
	for k, v := range item.headers {
		w.Header().Set(k, v)
	}
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "text/event-stream")
	}
	w.WriteHeader(item.status)
	fl := w.(http.Flusher)
	for i, ch := range item.chunks {
		io.WriteString(w, ch)
		fl.Flush()
		if item.chunkDelay > 0 && i != len(item.chunks)-1 {
			time.Sleep(item.chunkDelay)
		}
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestClient(t *testing.T, sidecarURL string, mutate func(*Config)) (*Client, *httptest.Server) {
	t.Helper()
	cfg := Config{Upstream: sidecarURL, Logger: discardLogger()}
	if mutate != nil {
		mutate(&cfg)
	}
	cli, err := New(cfg)
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	s := httptest.NewServer(cli)
	t.Cleanup(s.Close)
	return cli, s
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

func messagesAndTools(t *testing.T, raw string) ([][]byte, string) {
	t.Helper()
	doc, err := delta.ParseDocument([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	rawMsgs, _ := doc.Get("messages")
	msgs, err := delta.SplitArray(rawMsgs)
	if err != nil {
		t.Fatal(err)
	}
	rawTools, _ := doc.Get("tools")
	th, _ := delta.ToolsHash(rawTools)
	return msgs, th
}

func TestDeltaFlowAndHeaders(t *testing.T) {
	sidecar := &testSidecar{}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	cli, front := newTestClient(t, sc.URL, nil)

	raw1 := "{\n \"model\": \"m\", \"seed\": 1e2, \"precise\": 12345678901234567890.5,\n" +
		" \"messages\": [ {\"role\":\"system\",\"content\":\"sys\"}, {\"role\":\"user\",\"content\":\"你好\"} ],\n" +
		" \"tools\": [ {\"type\":\"function\",\"function\":{\"name\":\"f\",\"parameters\":{}}} ],\n" +
		" \"stream\": false\n}"
	doc1, _ := delta.ParseDocument([]byte(raw1))
	msgs1, tools1 := messagesAndTools(t, raw1)
	chain1, _ := delta.PrefixChain(msgs1, "")

	sidecar.push(planResponse{headers: map[string]string{
		"X-Plan":         "yes",
		"X-Delta-Custom": "leak",
	}})
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions?beta=1", []byte(raw1), map[string]string{
		"Content-Type":       "application/json",
		"X-Custom":           "keep",
		"Authorization":      "Bearer t",
		delta.HeaderPrefixID: "stale",
	})
	if resp.StatusCode != http.StatusOK || string(body) != `{"ok":true}` {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	if resp.Header.Get("X-Plan") != "yes" {
		t.Fatal("custom response header not forwarded")
	}
	for k := range resp.Header {
		if strings.HasPrefix(strings.ToLower(k), "x-delta-") {
			t.Fatalf("protocol header leaked to caller: %s=%q", k, resp.Header.Get(k))
		}
	}
	calls := sidecar.recorded()
	if len(calls) != 1 {
		t.Fatalf("calls = %d", len(calls))
	}
	c0 := calls[0]
	if c0.Method != http.MethodPost || c0.Path != "/v1/chat/completions" || c0.RawQuery != "beta=1" ||
		c0.Encoding != "zstd" || c0.Header.Get(delta.HeaderVersion) != delta.ProtocolVersion {
		t.Fatalf("call0 = %+v", c0)
	}
	if c0.Body != string(doc1.Bytes()) {
		t.Fatalf("call0 body =\n%s\nwant\n%s", c0.Body, doc1.Bytes())
	}
	if c0.Header.Get(delta.HeaderPrefixID) != "" || c0.Header.Get(delta.HeaderToolsID) != "" ||
		c0.Header.Get("X-Custom") != "keep" || c0.Header.Get("Authorization") != "Bearer t" ||
		c0.Header.Get("Content-Encoding") != "zstd" {
		t.Fatalf("call0 headers = %v", c0.Header)
	}

	// Turn 2: full history locally -> suffix sent to sidecar.
	raw2 := `{"model":"m","seed":1e2,"precise":12345678901234567890.5,"messages":[` +
		`{"role":"system","content":"sys"},{"role":"user","content":"你好"},` +
		`{"role":"assistant","content":"reply"},{"role":"user","content":"next"}],` +
		`"tools":[{"type":"function","function":{"name":"f","parameters":{}}}],"stream":false}`
	msgs2, _ := messagesAndTools(t, raw2)
	chain2, _ := delta.PrefixChain(msgs2, "")
	sidecar.push(planResponse{})
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw2), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("turn2 status=%d body=%s", resp.StatusCode, body)
	}
	calls = sidecar.recorded()
	c1 := calls[1]
	if c1.Encoding != "zstd" || c1.Header.Get(delta.HeaderPrefixID) != chain1[1] ||
		c1.Header.Get(delta.HeaderToolsID) != tools1 {
		t.Fatalf("call1 enc=%s prefix=%s tools=%s", c1.Encoding, c1.Header.Get(delta.HeaderPrefixID), c1.Header.Get(delta.HeaderToolsID))
	}
	docCall1, _ := delta.ParseDocument([]byte(c1.Body))
	m1raw, _ := docCall1.Get("messages")
	sent1, _ := delta.SplitArray(m1raw)
	if len(sent1) != 2 || !strings.Contains(string(sent1[0]), "reply") || !strings.Contains(string(sent1[1]), "next") {
		t.Fatalf("suffix messages = %v", sent1)
	}
	if docCall1.Has("tools") {
		t.Fatal("tools were not elided")
	}
	if seed, _ := docCall1.Get("seed"); string(seed) != "1e2" {
		t.Fatalf("seed raw = %q", seed)
	}

	// Turn 3: branch from first message.
	raw3 := `{"model":"m","messages":[{"role":"system","content":"sys"},{"role":"user","content":"branch"}],` +
		`"tools":[{"type":"function","function":{"name":"f","parameters":{}}}],"stream":false}`
	msgs3, _ := messagesAndTools(t, raw3)
	chain3, _ := delta.PrefixChain(msgs3, "")
	sidecar.push(planResponse{})
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw3), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("turn3 failed")
	}
	calls = sidecar.recorded()
	c2 := calls[2]
	if c2.Header.Get(delta.HeaderPrefixID) != chain3[0] || c2.Header.Get(delta.HeaderToolsID) != tools1 {
		t.Fatalf("call2 prefix=%s tools=%s", c2.Header.Get(delta.HeaderPrefixID), c2.Header.Get(delta.HeaderToolsID))
	}
	docCall2, _ := delta.ParseDocument([]byte(c2.Body))
	m2raw, _ := docCall2.Get("messages")
	sent2, _ := delta.SplitArray(m2raw)
	if len(sent2) != 1 || !strings.Contains(string(sent2[0]), "branch") {
		t.Fatalf("branch suffix = %v", sent2)
	}

	// Turn 4: changed tools are sent inline; message prefix still elided.
	raw4 := `{"model":"m","messages":[{"role":"system","content":"sys"},{"role":"user","content":"branch"},` +
		`{"role":"user","content":"more"}],"tools":[{"type":"function","function":{"name":"f","parameters":{}}},` +
		`{"type":"function","function":{"name":"g","parameters":{}}}],"stream":false}`
	msgs4, _ := messagesAndTools(t, raw4)
	chain4, _ := delta.PrefixChain(msgs4, "")
	sidecar.push(planResponse{})
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw4), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("turn4 failed")
	}
	calls = sidecar.recorded()
	c3 := calls[3]
	if c3.Header.Get(delta.HeaderPrefixID) != chain4[1] || c3.Header.Get(delta.HeaderToolsID) != "" {
		t.Fatalf("call3 prefix=%s tools=%q", c3.Header.Get(delta.HeaderPrefixID), c3.Header.Get(delta.HeaderToolsID))
	}
	docCall3, _ := delta.ParseDocument([]byte(c3.Body))
	if !docCall3.Has("tools") {
		t.Fatal("changed tools missing from payload")
	}
	m3raw, _ := docCall3.Get("messages")
	sent3, _ := delta.SplitArray(m3raw)
	if len(sent3) != 1 || !strings.Contains(string(sent3[0]), "more") {
		t.Fatalf("turn4 suffix = %v", sent3)
	}

	_ = chain2
	stats := cli.Stats()
	if stats.Metrics.Requests != 4 || stats.Metrics.DeltaRequests != 3 || stats.Metrics.ToolsElided != 2 {
		t.Fatalf("metrics = %+v", stats.Metrics)
	}
	if stats.Metrics.DeltaMisses != 0 || stats.Metrics.SavedPct <= 0 ||
		stats.PrefixCache.Entries == 0 || stats.ToolsCache.Entries != 2 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestHealOn409(t *testing.T) {
	sidecar := &testSidecar{}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	cli, front := newTestClient(t, sc.URL, nil)

	m0 := `{"role":"system","content":"sys"}`
	m1 := `{"role":"user","content":"one"}`
	m2 := `{"role":"user","content":"two"}`
	m3 := `{"role":"user","content":"three"}`
	tools := `[{"type":"function","function":{"name":"f","parameters":{}}}]`
	raw1 := fmt.Sprintf(`{"model":"m","messages":[%s,%s],"tools":%s}`, m0, m1, tools)
	sidecar.push(planResponse{})
	resp, _ := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw1), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("turn1 failed")
	}
	msgs1, th := messagesAndTools(t, raw1)
	chain1, _ := delta.PrefixChain(msgs1, "")

	raw2 := fmt.Sprintf(`{"model":"m","messages":[%s,%s,%s],"tools":%s}`, m0, m1, m2, tools)
	sidecar.push(
		planResponse{status: http.StatusConflict, headers: map[string]string{delta.HeaderMiss: "prefix"}, body: `{"error":{"message":"miss"}}`},
		planResponse{body: `{"id":"healed"}`},
	)
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw2), nil)
	if resp.StatusCode != http.StatusOK || string(body) != `{"id":"healed"}` {
		t.Fatalf("prefix heal status=%d body=%s", resp.StatusCode, body)
	}
	calls := sidecar.recorded()
	if len(calls) != 3 {
		t.Fatalf("calls after prefix heal = %d", len(calls))
	}
	if calls[1].Header.Get(delta.HeaderPrefixID) != chain1[1] || calls[1].Header.Get(delta.HeaderToolsID) != th {
		t.Fatalf("first attempt headers = %v", calls[1].Header)
	}
	if calls[2].Header.Get(delta.HeaderPrefixID) != "" || calls[2].Header.Get(delta.HeaderToolsID) != th {
		t.Fatalf("retry headers = prefix:%q tools:%q", calls[2].Header.Get(delta.HeaderPrefixID), calls[2].Header.Get(delta.HeaderToolsID))
	}
	if calls[1].RemoteAddr != calls[2].RemoteAddr {
		t.Fatalf("retry did not reuse upstream connection: %q vs %q", calls[1].RemoteAddr, calls[2].RemoteAddr)
	}
	doc2, _ := delta.ParseDocument([]byte(calls[2].Body))
	m2raw, _ := doc2.Get("messages")
	sent2, _ := delta.SplitArray(m2raw)
	if len(sent2) != 3 || doc2.Has("tools") {
		t.Fatalf("retry body messages=%d tools=%v", len(sent2), doc2.Has("tools"))
	}

	// Tools miss keeps the prefix header and resends tools inline.
	raw3 := fmt.Sprintf(`{"model":"m","messages":[%s,%s,%s,%s],"tools":%s}`, m0, m1, m2, m3, tools)
	msgs3, _ := messagesAndTools(t, raw3)
	chain3, _ := delta.PrefixChain(msgs3, "")
	sidecar.push(
		planResponse{status: http.StatusConflict, headers: map[string]string{delta.HeaderMiss: "tools"}},
		planResponse{},
	)
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw3), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("tools heal failed")
	}
	calls = sidecar.recorded()
	if len(calls) != 5 {
		t.Fatalf("calls after tools heal = %d", len(calls))
	}
	first, retry := calls[3], calls[4]
	if first.Header.Get(delta.HeaderPrefixID) != chain3[2] || first.Header.Get(delta.HeaderToolsID) != th {
		t.Fatalf("tools first attempt = %v", first.Header)
	}
	if retry.Header.Get(delta.HeaderPrefixID) != chain3[2] || retry.Header.Get(delta.HeaderToolsID) != "" {
		t.Fatalf("tools retry headers = prefix:%q tools:%q", retry.Header.Get(delta.HeaderPrefixID), retry.Header.Get(delta.HeaderToolsID))
	}
	docRetry, _ := delta.ParseDocument([]byte(retry.Body))
	if !docRetry.Has("tools") {
		t.Fatal("tools not resent on retry")
	}

	// 409 without X-Delta-Miss is passed through without retry.
	sidecar.push(planResponse{status: http.StatusConflict, body: `{"error":{"message":"upstream conflict"}}`})
	raw4 := fmt.Sprintf(`{"model":"m","messages":[%s,%s,%s,%s,%s],"tools":%s}`, m0, m1, m2, m3, `{"role":"user","content":"four"}`, tools)
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw4), nil)
	if resp.StatusCode != http.StatusConflict || string(body) != `{"error":{"message":"upstream conflict"}}` {
		t.Fatalf("passthrough 409 status=%d body=%s", resp.StatusCode, body)
	}
	if got := len(sidecar.recorded()); got != 6 {
		t.Fatalf("calls = %d, want 6", got)
	}
	stats := cli.Stats()
	if stats.Metrics.DeltaMisses != 2 {
		t.Fatalf("delta_misses = %d", stats.Metrics.DeltaMisses)
	}
}

func TestNoAckMeansNoCaching(t *testing.T) {
	sidecar := &testSidecar{}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	cli, front := newTestClient(t, sc.URL, nil)

	raw := `{"model":"m","messages":[{"role":"user","content":"a"}],"tools":[{"name":"f"}]}`
	sidecar.push(planResponse{suppressAck: true})
	resp, _ := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("first request failed")
	}
	if cli.Stats().PrefixCache.Entries != 0 || cli.Stats().ToolsCache.Entries != 0 {
		t.Fatalf("caches should remain empty: %+v", cli.Stats())
	}

	raw2 := `{"model":"m","messages":[{"role":"user","content":"a"},{"role":"user","content":"b"}],"tools":[{"name":"f"}]}`
	sidecar.push(planResponse{})
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw2), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("second request failed")
	}
	calls := sidecar.recorded()
	if calls[1].Header.Get(delta.HeaderPrefixID) != "" || calls[1].Header.Get(delta.HeaderToolsID) != "" {
		t.Fatalf("second request should be full: %v", calls[1].Header)
	}
	stats := cli.Stats()
	if stats.Metrics.DeltaRequests != 0 || stats.Metrics.ToolsElided != 0 || stats.PrefixCache.Entries == 0 || stats.ToolsCache.Entries != 1 {
		t.Fatalf("stats after ack = %+v", stats)
	}
}

func TestCompressedIncomingAndValidation(t *testing.T) {
	sidecar := &testSidecar{}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	_, front := newTestClient(t, sc.URL, nil)

	payload := `{"messages":[{"role":"user","content":"gzip in 你好"}]}`
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write([]byte(payload))
	zw.Close()
	sidecar.push(planResponse{})
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", gz.Bytes(),
		map[string]string{"Content-Encoding": "gzip"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("gzip in status=%d body=%s", resp.StatusCode, body)
	}
	calls := sidecar.recorded()
	if calls[0].Encoding != "zstd" || calls[0].Body != payload {
		t.Fatalf("gzip in call enc=%s body=%s", calls[0].Encoding, calls[0].Body)
	}

	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte("not gzip"),
		map[string]string{"Content-Encoding": "gzip"})
	requireProblem(t, resp, body, http.StatusBadRequest)
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(payload),
		map[string]string{"Content-Encoding": "br"})
	requireProblem(t, resp, body, http.StatusUnsupportedMediaType)
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte("{bad"), nil)
	requireProblem(t, resp, body, http.StatusBadRequest)
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(`[]`), nil)
	requireProblem(t, resp, body, http.StatusBadRequest)
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(`{"messages":"x"}`), nil)
	requireProblem(t, resp, body, http.StatusBadRequest)
}

func TestPassthroughTransparentAndFlush(t *testing.T) {
	sidecar := &testSidecar{}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	cli, front := newTestClient(t, sc.URL, nil)

	// Large passthrough bodies are forwarded transparently without
	// recompression or buffering.
	big := bytes.Repeat([]byte("0123456789abcdef"), 200)
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/messages?beta=1", big,
		map[string]string{"X-Pass": "keep", "Content-Type": "text/plain"})
	if resp.StatusCode != http.StatusOK || string(body) != "passthrough-ok:POST:/v1/messages?beta=1" {
		t.Fatalf("passthrough status=%d body=%q", resp.StatusCode, body)
	}
	if resp.Header.Get("X-Upstream") != "yes" {
		t.Fatal("upstream response header missing")
	}
	for k := range resp.Header {
		if strings.HasPrefix(strings.ToLower(k), "x-delta-") {
			t.Fatalf("protocol header leaked: %s", k)
		}
	}
	calls := sidecar.recorded()
	last := calls[len(calls)-1]
	if last.Method != http.MethodPost || last.Path != "/v1/messages" || last.RawQuery != "beta=1" ||
		last.Encoding != "" || !bytes.Equal(last.RawBody, big) || last.Header.Get("X-Pass") != "keep" ||
		last.Header.Get("X-Forwarded-For") == "" {
		t.Fatalf("passthrough call: %+v", last)
	}

	// Incoming gzip passthrough is forwarded unchanged.
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write([]byte("gzip passthrough"))
	zw.Close()
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/messages", gz.Bytes(),
		map[string]string{"Content-Encoding": "gzip"})
	if resp.StatusCode != http.StatusOK {
		t.Fatal("gzip passthrough failed")
	}
	calls = sidecar.recorded()
	last = calls[len(calls)-1]
	if last.Encoding != "gzip" || !bytes.Equal(last.RawBody, gz.Bytes()) {
		t.Fatalf("gzip passthrough altered: enc=%q len=%d", last.Encoding, len(last.RawBody))
	}

	// Percent-encoded spaces are preserved; encoded slashes are rejected.
	resp, _ = doRequest(t, http.MethodGet, front.URL+"/v1/items/a%20b?x=1", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("escaped path passthrough failed")
	}
	calls = sidecar.recorded()
	last = calls[len(calls)-1]
	if last.EscapedPath != "/v1/items/a%20b" || last.RawQuery != "x=1" {
		t.Fatalf("escaped path = %q query=%q", last.EscapedPath, last.RawQuery)
	}
	resp, body = doRequest(t, http.MethodGet, front.URL+"/v1/items/a%2Fb", nil, nil)
	requireProblem(t, resp, body, http.StatusBadRequest)
	resp, body = doRequest(t, http.MethodGet, front.URL+"/a/../b", nil, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("dot segment status=%d body=%s", resp.StatusCode, body)
	}

	// Redirects are returned, not followed.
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

	// Passthrough SSE streams and strips protocol headers.
	resp, body = doRequest(t, http.MethodGet, front.URL+"/stream?sse=1", nil, nil)
	if resp.StatusCode != http.StatusOK || string(body) != "data: p1\n\ndata: p2\n\n" {
		t.Fatalf("sse passthrough status=%d body=%q", resp.StatusCode, body)
	}
	if resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("content-type = %q", resp.Header.Get("Content-Type"))
	}

	// Local /delta/flush clears client caches without forwarding upstream.
	raw := `{"model":"m","messages":[{"role":"user","content":"seed"}],"tools":[{"name":"t"}]}`
	sidecar.push(planResponse{})
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("seed failed")
	}
	if cli.Stats().PrefixCache.Entries == 0 || cli.Stats().ToolsCache.Entries == 0 {
		t.Fatal("seed did not populate caches")
	}
	callsBeforeFlush := len(sidecar.recorded())
	resp, body = doRequest(t, http.MethodPost, front.URL+"/delta/flush", nil, nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "flushed") {
		t.Fatalf("flush status=%d body=%s", resp.StatusCode, body)
	}
	if got := len(sidecar.recorded()); got != callsBeforeFlush {
		t.Fatalf("flush forwarded upstream: calls %d -> %d", callsBeforeFlush, got)
	}
	if cli.Stats().PrefixCache.Entries != 0 || cli.Stats().ToolsCache.Entries != 0 {
		t.Fatal("local flush did not clear caches")
	}
	sidecar.push(planResponse{})
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("post-flush request failed")
	}
	calls = sidecar.recorded()
	last = calls[len(calls)-1]
	if last.Header.Get(delta.HeaderPrefixID) != "" || last.Header.Get(delta.HeaderToolsID) != "" {
		t.Fatalf("post-flush request should be full: %v", last.Header)
	}

	// Unknown /delta/* paths are not proxied.
	callsBeforeUnknown := len(sidecar.recorded())
	resp, body = doRequest(t, http.MethodGet, front.URL+"/delta/unknown", nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound)
	if got := len(sidecar.recorded()); got != callsBeforeUnknown {
		t.Fatal("unknown control path was proxied")
	}
}

func TestStreamingResponse(t *testing.T) {
	sidecar := &testSidecar{}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	_, front := newTestClient(t, sc.URL, nil)

	sidecar.push(planResponse{
		chunks:     []string{"data: one\n\n", "data: two\n\n"},
		chunkDelay: 300 * time.Millisecond,
	})
	start := time.Now()
	req, _ := http.NewRequest(http.MethodPost, front.URL+"/v1/chat/completions",
		strings.NewReader(`{"messages":[{"role":"user","content":"x"}]}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := testClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if line != "data: one\n" {
		t.Fatalf("first line = %q", line)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("first chunk delayed %v", elapsed)
	}
	rest, _ := io.ReadAll(reader)
	if string(rest) != "\ndata: two\n\n" {
		t.Fatalf("rest = %q", rest)
	}
	if resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("content-type = %q", resp.Header.Get("Content-Type"))
	}
	for k := range resp.Header {
		if strings.HasPrefix(strings.ToLower(k), "x-delta-") {
			t.Fatalf("protocol header leaked: %s", k)
		}
	}
}

type errorTransport struct{}

func (errorTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("sidecar unavailable")
}

func TestErrorsAndLimits(t *testing.T) {
	sidecar := &testSidecar{}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	_, front := newTestClient(t, sc.URL, func(c *Config) {
		c.MaxRequestBytes = 512
	})

	big := []byte(`{"messages":[{"role":"user","content":"` + strings.Repeat("a", 1024) + `"}]}`)
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", big, nil)
	requireProblem(t, resp, body, http.StatusRequestEntityTooLarge)
	wire, enc, err := delta.Compress(big, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(wire) >= 512 {
		t.Fatalf("test setup: wire size %d", len(wire))
	}
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", wire,
		map[string]string{"Content-Encoding": enc})
	requireProblem(t, resp, body, http.StatusRequestEntityTooLarge)

	resp, body = doRequest(t, http.MethodGet, front.URL+"/v1/chat/completions", nil, nil)
	if p := requireProblem(t, resp, body, http.StatusMethodNotAllowed); resp.Header.Get("Allow") != "POST" {
		t.Fatalf("allow=%q detail=%q", resp.Header.Get("Allow"), p.Detail)
	}
	resp, body = doRequest(t, http.MethodPost, front.URL+"/healthz", nil, nil)
	requireProblem(t, resp, body, http.StatusMethodNotAllowed)
	resp, _ = doRequest(t, http.MethodGet, front.URL+"/healthz", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz status=%d", resp.StatusCode)
	}
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/delta/stats", nil, nil)
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("stats POST status=%d", resp.StatusCode)
	}

	_, badFront := newTestClient(t, "http://sidecar.invalid", func(c *Config) {
		c.Transport = errorTransport{}
	})
	resp, body = doRequest(t, http.MethodPost, badFront.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"x"}]}`), nil)
	requireProblem(t, resp, body, http.StatusBadGateway)
	resp, body = doRequest(t, http.MethodGet, badFront.URL+"/v1/models", nil, nil)
	requireProblem(t, resp, body, http.StatusBadGateway)

	// Deep nesting is rejected without crashing.
	deep := []byte(`{"messages":` + strings.Repeat("[", delta.MaxNestingDepth+2) + strings.Repeat("]", delta.MaxNestingDepth+2) + `}`)
	_, deepFront := newTestClient(t, sc.URL, nil)
	resp, body = doRequest(t, http.MethodPost, deepFront.URL+"/v1/chat/completions", deep, nil)
	requireProblem(t, resp, body, http.StatusBadRequest)
}

func TestConcurrentRequests(t *testing.T) {
	sidecar := &testSidecar{}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	cli, front := newTestClient(t, sc.URL, nil)

	const n = 16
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
			if resp.StatusCode != http.StatusOK {
				errs <- fmt.Errorf("request %d: status=%d", i, resp.StatusCode)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if stats := cli.Stats(); stats.Metrics.Requests != n || stats.Metrics.DeltaRequests != 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestEndToEnd(t *testing.T) {
	type upstreamRec struct{ body []byte }
	var mu sync.Mutex
	var records []upstreamRec
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		records = append(records, upstreamRec{body: body})
		mu.Unlock()
		if r.URL.Path == "/v1/models" {
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"models":[]}`)
			return
		}
		var parsed struct {
			Stream bool `json:"stream"`
		}
		json.Unmarshal(body, &parsed)
		if parsed.Stream {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fl := w.(http.Flusher)
			io.WriteString(w, "data: a\n\n")
			fl.Flush()
			io.WriteString(w, "data: b\n\n")
			fl.Flush()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"ok":true}`)
	}))
	defer upstream.Close()

	deltaSrv, err := server.New(server.Config{Upstream: upstream.URL, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	srvHTTP := httptest.NewServer(deltaSrv)
	defer srvHTTP.Close()
	cli, err := New(Config{Upstream: srvHTTP.URL, Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	clientHTTP := httptest.NewServer(cli)
	defer clientHTTP.Close()

	m0 := `{"role":"system","content":"sys"}`
	m1 := `{"role":"user","content":"你好"}`
	m2 := `{"role":"assistant","content":"hi"}`
	m3 := `{"role":"user","content":"more"}`
	m4 := `{"role":"user","content":"stream"}`
	tools := `[{"type":"function","function":{"name":"f","parameters":{}}}]`
	inputs := []string{
		fmt.Sprintf(`{"model":"m","seed":1e2,"precise":12345678901234567890.5,"messages":[%s,%s],"tools":%s,"stream":false}`, m0, m1, tools),
		fmt.Sprintf(`{"model":"m","seed":1e2,"precise":12345678901234567890.5,"messages":[%s,%s,%s],"tools":%s,"stream":false}`, m0, m1, m2, tools),
		fmt.Sprintf(`{"model":"m","seed":1e2,"precise":12345678901234567890.5,"messages":[%s,%s,%s,%s],"tools":%s,"stream":false}`, m0, m1, m2, m3, tools),
	}
	for i, in := range inputs {
		resp, body := doRequest(t, http.MethodPost, clientHTTP.URL+"/v1/chat/completions", []byte(in), nil)
		if resp.StatusCode != http.StatusOK || string(body) != `{"ok":true}` {
			t.Fatalf("turn %d status=%d body=%s", i, resp.StatusCode, body)
		}
	}
	streamInput := fmt.Sprintf(`{"model":"m","seed":1e2,"precise":12345678901234567890.5,"messages":[%s,%s,%s,%s,%s],"tools":%s,"stream":true}`, m0, m1, m2, m3, m4, tools)
	resp, body := doRequest(t, http.MethodPost, clientHTTP.URL+"/v1/chat/completions", []byte(streamInput), nil)
	if resp.StatusCode != http.StatusOK || string(body) != "data: a\n\ndata: b\n\n" {
		t.Fatalf("stream status=%d body=%q", resp.StatusCode, body)
	}

	mu.Lock()
	if len(records) != 4 {
		mu.Unlock()
		t.Fatalf("upstream records = %d", len(records))
	}
	wantMsgCounts := []int{2, 3, 4, 5}
	for i, rec := range records {
		doc, err := delta.ParseDocument(rec.body)
		if err != nil {
			mu.Unlock()
			t.Fatalf("upstream turn %d parse: %v", i, err)
		}
		rawMsgs, _ := doc.Get("messages")
		msgs, _ := delta.SplitArray(rawMsgs)
		if len(msgs) != wantMsgCounts[i] {
			mu.Unlock()
			t.Fatalf("upstream turn %d messages = %d, want %d", i, len(msgs), wantMsgCounts[i])
		}
		if toolsRaw, ok := doc.Get("tools"); !ok || !strings.Contains(string(toolsRaw), `"name":"f"`) {
			mu.Unlock()
			t.Fatalf("upstream turn %d tools missing: %s", i, toolsRaw)
		}
		seed, _ := doc.Get("seed")
		precise, _ := doc.Get("precise")
		if string(seed) != "1e2" || string(precise) != "12345678901234567890.5" {
			mu.Unlock()
			t.Fatalf("upstream turn %d raw tokens changed: seed=%q precise=%q", i, seed, precise)
		}
	}
	mu.Unlock()

	// Passthrough end to end.
	resp, body = doRequest(t, http.MethodGet, clientHTTP.URL+"/v1/models?x=1", nil, nil)
	if resp.StatusCode != http.StatusOK || string(body) != `{"models":[]}` {
		t.Fatalf("passthrough status=%d body=%s", resp.StatusCode, body)
	}

	cs := cli.Stats()
	ss := deltaSrv.Stats()
	if cs.Metrics.Requests != 4 || cs.Metrics.DeltaRequests != 3 || cs.Metrics.ToolsElided != 3 {
		t.Fatalf("client metrics = %+v", cs.Metrics)
	}
	if ss.Metrics.Requests != 4 || ss.Metrics.DeltaHits != 3 || ss.Metrics.ToolsHits != 3 {
		t.Fatalf("server metrics = %+v", ss.Metrics)
	}
	if cs.Metrics.SavedPct <= 40 || ss.Metrics.WireSavedPct <= 40 {
		t.Fatalf("savings too low: client=%v server=%v", cs.Metrics.SavedPct, ss.Metrics.WireSavedPct)
	}
}

func TestConfigDefaultsAndValidation(t *testing.T) {
	bad := []Config{
		{},
		{Upstream: "not a url"},
		{Upstream: "ftp://example.com"},
		{Upstream: "http://example.com/?x=1"},
		{Upstream: "http://example.com/?"},
		{Upstream: "http://example.com/#frag"},
		{Upstream: "http://example.com", Endpoint: "no-slash"},
		{Upstream: "http://example.com", Endpoint: "/"},
		{Upstream: "http://example.com", Endpoint: "/healthz"},
		{Upstream: "http://example.com", Endpoint: "/delta/stats"},
		{Upstream: "http://example.com", Endpoint: "/delta/custom"},
		{Upstream: "http://example.com", Endpoint: "/v1/chat?x=1"},
		{Upstream: "http://example.com", MaxRequestBytes: -1},
		{Upstream: "http://example.com", MaxMessages: -1},
		{Upstream: "http://example.com", MaxJSONNodes: -1},
		{Upstream: "http://example.com", CompressionLevel: -1},
		{Upstream: "http://example.com", CompressionLevel: 23},
		{Upstream: "http://example.com", PrefixCacheBytes: -1},
		{Upstream: "http://example.com", ToolsCacheBytes: -1},
		{Upstream: "http://example.com", CacheTTL: -1},
		{Upstream: "http://example.com", UpstreamResponseHeaderTimeout: -1},
	}
	for i, cfg := range bad {
		if _, err := New(cfg); err == nil {
			t.Errorf("case %d: expected error for %+v", i, cfg)
		}
	}
	cli, err := New(Config{Upstream: "http://user:secret@example.com/", Logger: discardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if cli.cfg.Endpoint != defaultEndpoint || cli.cfg.MaxRequestBytes != defaultMaxRequestBytes ||
		cli.cfg.MaxMessages != defaultMaxMessages || cli.cfg.MaxJSONNodes != defaultMaxJSONNodes ||
		cli.cfg.CompressionLevel != defaultCompressionLevel ||
		cli.cfg.PrefixCacheBytes != defaultPrefixCacheBytes ||
		cli.cfg.ToolsCacheBytes != defaultToolsCacheBytes ||
		cli.cfg.CacheTTL != 0 || cli.cfg.UpstreamResponseHeaderTimeout != 0 {
		t.Fatalf("defaults not applied: %+v", cli.cfg)
	}
	if got := cli.Stats().Upstream; got != "http://example.com/" {
		t.Fatalf("upstream not sanitized: %q", got)
	}
}

func TestRetryConsistency(t *testing.T) {
	sidecar := &testSidecar{chatPath: "/sidecar/custom/chat"}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	_, front := newTestClient(t, sc.URL+"/sidecar", func(c *Config) {
		c.Endpoint = "/custom/chat"
	})

	raw1 := `{"model":"m","messages":[{"role":"user","content":"a"}]}`
	sidecar.push(planResponse{})
	resp, _ := doRequest(t, http.MethodPost, front.URL+"/custom/chat", []byte(raw1), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("turn1 failed")
	}
	raw2 := `{"model":"m","messages":[{"role":"user","content":"a"},{"role":"user","content":"b"}]}`
	sidecar.push(
		planResponse{status: http.StatusConflict, headers: map[string]string{delta.HeaderMiss: "prefix"}},
		planResponse{},
	)
	resp, body := doRequest(t, http.MethodPost, front.URL+"/custom/chat?x=1&y=2", []byte(raw2), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("retry turn status=%d body=%s", resp.StatusCode, body)
	}
	calls := sidecar.recorded()
	if len(calls) != 3 {
		t.Fatalf("calls = %d", len(calls))
	}
	first, retry := calls[1], calls[2]
	for _, c := range []sidecarCall{first, retry} {
		if c.EscapedPath != "/sidecar/custom/chat" || c.RawQuery != "x=1&y=2" {
			t.Fatalf("attempt target = %s?%s", c.EscapedPath, c.RawQuery)
		}
	}
	for _, h := range []string{"X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
		if first.Header.Get(h) == "" || first.Header.Get(h) != retry.Header.Get(h) {
			t.Fatalf("%s differs: first=%q retry=%q", h, first.Header.Get(h), retry.Header.Get(h))
		}
	}
	if first.Header.Get(delta.HeaderPrefixID) == "" || retry.Header.Get(delta.HeaderPrefixID) != "" {
		t.Fatalf("prefix headers first=%q retry=%q", first.Header.Get(delta.HeaderPrefixID), retry.Header.Get(delta.HeaderPrefixID))
	}
}

func TestBasicAuthAndForwardedHeaders(t *testing.T) {
	sidecar := &testSidecar{}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	_, front := newTestClient(t, strings.Replace(sc.URL, "http://", "http://user:pass@", 1), nil)

	sidecar.push(planResponse{})
	resp, _ := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
		[]byte(`{"model":"m","messages":[{"role":"user","content":"x"}]}`), map[string]string{
			"X-Forwarded-Host":  "caller.example",
			"X-Forwarded-Proto": "https",
			"X-Forwarded-For":   "203.0.113.1",
		})
	if resp.StatusCode != http.StatusOK {
		t.Fatal("request failed")
	}
	call := sidecar.recorded()[0]
	if got := call.Header.Get("Authorization"); got != "Basic dXNlcjpwYXNz" {
		t.Fatalf("Authorization = %q", got)
	}
	if call.Header.Get("X-Forwarded-Host") == "caller.example" ||
		call.Header.Get("X-Forwarded-Proto") == "https" ||
		strings.Contains(call.Header.Get("X-Forwarded-For"), "203.0.113.1") {
		t.Fatalf("untrusted forwarded headers preserved: %v", call.Header)
	}

	sidecar2 := &testSidecar{}
	scTrusted := httptest.NewServer(sidecar2)
	defer scTrusted.Close()
	_, trustedFront := newTestClient(t, strings.Replace(scTrusted.URL, "http://", "http://user:pass@", 1), func(c *Config) {
		c.TrustForwardedHeaders = true
	})
	sidecar2.push(planResponse{})
	_, _ = doRequest(t, http.MethodPost, trustedFront.URL+"/v1/chat/completions",
		[]byte(`{"model":"m","messages":[{"role":"user","content":"x"}]}`), map[string]string{
			"X-Forwarded-Host":  "caller.example",
			"X-Forwarded-Proto": "https",
			"X-Forwarded-For":   "203.0.113.1",
		})
	call = sidecar2.recorded()[0]
	if call.Header.Get("X-Forwarded-Host") != "caller.example" ||
		call.Header.Get("X-Forwarded-Proto") != "https" ||
		!strings.HasPrefix(call.Header.Get("X-Forwarded-For"), "203.0.113.1, ") {
		t.Fatalf("trusted forwarded headers = %v", call.Header)
	}
}

func TestMaxMessagesNodesAndMultimodal(t *testing.T) {
	sidecar := &testSidecar{}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	_, front := newTestClient(t, sc.URL, func(c *Config) {
		c.MaxMessages = 3
		c.MaxJSONNodes = 20000
	})

	imageData := "data:image/png;base64," + strings.Repeat("QUJDRA==", 2048)
	msg1 := `{"role":"user","content":[{"type":"text","text":"what is this?"},{"type":"image_url","image_url":{"url":"` + imageData + `"}}]}`
	msg2 := `{"role":"assistant","content":"a cat"}`
	msg3 := `{"role":"user","content":"more detail"}`
	raw1 := `{"model":"vision","messages":[` + msg1 + `,` + msg2 + `]}`
	sidecar.push(planResponse{})
	resp, body := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw1), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("multimodal status=%d body=%s", resp.StatusCode, body)
	}
	calls := sidecar.recorded()
	if !strings.Contains(calls[0].Body, imageData) {
		t.Fatal("multimodal first request lost image payload")
	}

	raw2 := `{"model":"vision","messages":[` + msg1 + `,` + msg2 + `,` + msg3 + `]}`
	sidecar.push(planResponse{})
	resp, _ = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(raw2), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatal("multimodal delta failed")
	}
	calls = sidecar.recorded()
	second := calls[1]
	if second.Header.Get(delta.HeaderPrefixID) == "" || strings.Contains(second.Body, imageData) {
		t.Fatalf("image prefix was not elided: prefix=%q bodyLen=%d", second.Header.Get(delta.HeaderPrefixID), len(second.Body))
	}
	if !strings.Contains(second.Body, "more detail") {
		t.Fatalf("suffix missing: %s", second.Body)
	}

	tooMany := `{"messages":[{"role":"user","content":"a"},{"role":"user","content":"b"},{"role":"user","content":"c"},{"role":"user","content":"d"}]}`
	resp, body = doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions", []byte(tooMany), nil)
	requireProblem(t, resp, body, http.StatusRequestEntityTooLarge)

	_, smallFront := newTestClient(t, sc.URL, func(c *Config) { c.MaxJSONNodes = 5 })
	resp, body = doRequest(t, http.MethodPost, smallFront.URL+"/v1/chat/completions",
		[]byte(`{"messages":[{"role":"user","content":"a"}],"extra":{"k":[1,2,3]}}`), nil)
	requireProblem(t, resp, body, http.StatusRequestEntityTooLarge)
}

func TestDeltaNamespaceRootRejected(t *testing.T) {
	sidecar := &testSidecar{}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	_, front := newTestClient(t, sc.URL, nil)
	resp, body := doRequest(t, http.MethodGet, front.URL+"/delta", nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound)
	if got := len(sidecar.recorded()); got != 0 {
		t.Fatalf("sidecar called: %d", got)
	}
}

func TestUpstreamConnectionReuse(t *testing.T) {
	sidecar := &testSidecar{}
	sc := httptest.NewServer(sidecar)
	defer sc.Close()
	_, front := newTestClient(t, sc.URL, nil)
	for i := 0; i < 3; i++ {
		sidecar.push(planResponse{})
		resp, _ := doRequest(t, http.MethodPost, front.URL+"/v1/chat/completions",
			[]byte(`{"model":"m","messages":[{"role":"user","content":"keepalive"}]}`), nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d", resp.StatusCode)
		}
	}
	calls := sidecar.recorded()
	if len(calls) != 3 {
		t.Fatalf("calls = %d", len(calls))
	}
	for i := 1; i < len(calls); i++ {
		if calls[i].RemoteAddr != calls[0].RemoteAddr {
			t.Fatalf("sidecar connection not reused: %q vs %q", calls[0].RemoteAddr, calls[i].RemoteAddr)
		}
	}
}

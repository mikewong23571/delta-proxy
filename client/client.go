package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mikewong23571/delta-proxy/delta"
	"github.com/mikewong23571/delta-proxy/internal/defaults"
	"github.com/mikewong23571/delta-proxy/internal/httpwire"
)

const (
	defaultEndpoint               = defaults.Endpoint
	defaultMaxRequestBytes        = defaults.MaxRequestBytes
	defaultCompressionLevel       = defaults.CompressionLevel
	defaultPrefixCacheBytes       = defaults.PrefixCacheBytes
	defaultToolsCacheBytes        = defaults.ToolsCacheBytes
	defaultMaxMessages            = defaults.MaxMessages
	defaultMaxJSONNodes           = defaults.MaxJSONNodes
	knownEntryBytes         int64 = 128 // 64-byte identifier + map/entry overhead estimate
)

// Config configures a Client.
//
// Zero values select documented defaults. CacheTTL and
// UpstreamResponseHeaderTimeout zero values mean no expiry and no timeout.
type Config struct {
	// Upstream is the base URL of the delta-proxy server. Required. Userinfo
	// is applied as HTTP Basic authorization when no Authorization header is
	// set. Query and fragment are rejected.
	Upstream string
	// Endpoint is the JSON chat endpoint participating in delta compression.
	// Defaults to /v1/chat/completions.
	Endpoint string
	// MaxRequestBytes bounds delta-endpoint request bodies and decompressed
	// payloads. Other paths are streamed without this limit. Defaults to
	// 64 MiB.
	MaxRequestBytes int64
	// MaxMessages bounds messages array length. Defaults to 10000.
	MaxMessages int
	// MaxJSONNodes bounds JSON structural complexity per parsed value.
	// Defaults to 200000.
	MaxJSONNodes int
	// CompressionLevel is the zstd level (1-22) used for outbound delta
	// payloads. Defaults to 3. High levels (>=18) may use significant encoder
	// memory.
	CompressionLevel int
	// PrefixCacheBytes and ToolsCacheBytes bound the known-identifier caches.
	PrefixCacheBytes int64
	ToolsCacheBytes  int64
	// CacheTTL is the sliding expiration for known identifiers. Zero
	// disables expiration.
	CacheTTL time.Duration
	// UpstreamResponseHeaderTimeout bounds waiting for upstream response
	// headers. Zero uses the net/http default (no timeout). Ignored when
	// Transport is set.
	UpstreamResponseHeaderTimeout time.Duration
	// Transport optionally replaces the upstream transport. It should have
	// DisableCompression set for transparent Content-Encoding handling.
	Transport http.RoundTripper
	// TrustForwardedHeaders preserves incoming X-Forwarded-For/Host/Proto
	// chains. Enable only when directly behind a trusted reverse proxy.
	TrustForwardedHeaders bool
	// Logger receives operational events. Defaults to slog.Default().
	Logger *slog.Logger
}

// Metrics are counters for the delta endpoint.
type Metrics struct {
	Requests      int64   `json:"requests"`
	DeltaRequests int64   `json:"delta_requests"`
	ToolsElided   int64   `json:"tools_elided"`
	DeltaMisses   int64   `json:"delta_misses"`
	RawBytes      int64   `json:"raw_bytes"`
	WireBytes     int64   `json:"wire_bytes"`
	SavedPct      float64 `json:"saved_pct"`
}

// Stats is a point-in-time snapshot exposed at GET /delta/stats.
type Stats struct {
	Upstream    string           `json:"upstream"`
	Metrics     Metrics          `json:"metrics"`
	PrefixCache delta.CacheStats `json:"prefix_cache"`
	ToolsCache  delta.CacheStats `json:"tools_cache"`
}

// Client is an http.Handler implementing the client side of delta-proxy.
type Client struct {
	cfg          Config
	upstream     *url.URL
	upstreamText string
	transport    http.RoundTripper
	proxy        *httputil.ReverseProxy
	logger       *slog.Logger

	prefixCache *delta.Cache[struct{}]
	toolsCache  *delta.Cache[struct{}]

	requests      atomic.Int64
	deltaRequests atomic.Int64
	toolsElided   atomic.Int64
	deltaMisses   atomic.Int64
	rawBytes      atomic.Int64
	wireBytes     atomic.Int64
}

// New validates cfg and returns a Client.
func New(cfg Config) (*Client, error) {
	upstream, err := httpwire.ValidateUpstream(cfg.Upstream)
	if err != nil {
		return nil, fmt.Errorf("client: %w", err)
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = defaultEndpoint
	}
	if err := httpwire.ValidateEndpoint(cfg.Endpoint); err != nil {
		return nil, fmt.Errorf("client: %w", err)
	}
	if cfg.MaxRequestBytes < 0 || cfg.MaxMessages < 0 || cfg.MaxJSONNodes < 0 ||
		cfg.CompressionLevel < 0 || cfg.PrefixCacheBytes < 0 || cfg.ToolsCacheBytes < 0 ||
		cfg.CacheTTL < 0 || cfg.UpstreamResponseHeaderTimeout < 0 {
		return nil, errors.New("client: numeric configuration values must not be negative")
	}
	if cfg.MaxRequestBytes == 0 {
		cfg.MaxRequestBytes = defaultMaxRequestBytes
	}
	if cfg.MaxMessages == 0 {
		cfg.MaxMessages = defaultMaxMessages
	}
	if cfg.MaxJSONNodes == 0 {
		cfg.MaxJSONNodes = defaultMaxJSONNodes
	}
	if cfg.CompressionLevel == 0 {
		cfg.CompressionLevel = defaultCompressionLevel
	}
	if cfg.CompressionLevel < 1 || cfg.CompressionLevel > 22 {
		return nil, fmt.Errorf("client: compression level must be between 1 and 22: %d", cfg.CompressionLevel)
	}
	if cfg.PrefixCacheBytes == 0 {
		cfg.PrefixCacheBytes = defaultPrefixCacheBytes
	}
	if cfg.ToolsCacheBytes == 0 {
		cfg.ToolsCacheBytes = defaultToolsCacheBytes
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	transport := cfg.Transport
	if transport == nil {
		transport = httpwire.NewTransport(cfg.UpstreamResponseHeaderTimeout)
	}

	c := &Client{
		cfg:          cfg,
		upstream:     upstream,
		upstreamText: httpwire.DisplayURL(upstream),
		transport:    transport,
		logger:       cfg.Logger,
		prefixCache:  delta.NewCache[struct{}](cfg.PrefixCacheBytes, cfg.CacheTTL),
		toolsCache:   delta.NewCache[struct{}](cfg.ToolsCacheBytes, cfg.CacheTTL),
	}
	base := transport
	c.proxy = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			httpwire.RewriteProxy(pr, upstream, pr.In.URL.Path != cfg.Endpoint, cfg.TrustForwardedHeaders)
		},
		ModifyResponse: func(resp *http.Response) error {
			if resp.Header != nil {
				httpwire.StripDeltaHeaders(resp.Header)
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() == nil {
				cfg.Logger.Error("upstream request failed", "method", r.Method, "path", r.URL.Path, "error", err)
			}
			httpwire.WriteProblem(w, http.StatusBadGateway, "upstream request failed")
		},
		Transport: &attemptTransport{base: base, client: c},
		ErrorLog:  slog.NewLogLogger(cfg.Logger.Handler(), slog.LevelError),
	}
	return c, nil
}

// CloseIdleConnections releases idle upstream connections.
func (c *Client) CloseIdleConnections() {
	if tr, ok := c.transport.(interface{ CloseIdleConnections() }); ok {
		tr.CloseIdleConnections()
	}
}

// ServeHTTP routes requests between control endpoints and the upstream proxy.
func (c *Client) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := httpwire.ValidateRequestPath(r.URL); err != nil {
		httpwire.WriteProblem(w, http.StatusBadRequest, "invalid request path")
		return
	}
	switch r.URL.Path {
	case httpwire.PathHealthz:
		httpwire.HandleMethod(w, r, http.MethodGet, func(w http.ResponseWriter) {
			httpwire.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		})
	case httpwire.PathStats:
		httpwire.HandleMethod(w, r, http.MethodGet, func(w http.ResponseWriter) {
			httpwire.WriteJSON(w, http.StatusOK, c.Stats())
		})
	case httpwire.PathFlush:
		httpwire.HandleMethod(w, r, http.MethodPost, func(w http.ResponseWriter) {
			c.prefixCache.Clear()
			c.toolsCache.Clear()
			httpwire.WriteJSON(w, http.StatusOK, map[string]string{"status": "flushed"})
		})
	case c.cfg.Endpoint:
		httpwire.HandleMethod(w, r, http.MethodPost, func(w http.ResponseWriter) {
			c.handleDelta(w, r)
		})
	default:
		if r.URL.Path == "/delta" || strings.HasPrefix(r.URL.Path, httpwire.DeltaPrefix) {
			httpwire.WriteProblem(w, http.StatusNotFound, "unknown control endpoint")
			return
		}
		c.proxy.ServeHTTP(w, r)
	}
}

// Stats returns a point-in-time metrics and cache snapshot.
func (c *Client) Stats() Stats {
	requests := c.requests.Load()
	deltaRequests := c.deltaRequests.Load()
	toolsElided := c.toolsElided.Load()
	deltaMisses := c.deltaMisses.Load()
	raw := c.rawBytes.Load()
	wire := c.wireBytes.Load()

	saved := 0.0
	if raw > 0 {
		saved = math.Round((1.0-float64(wire)/float64(raw))*10000) / 100
	}
	return Stats{
		Upstream: c.upstreamText,
		Metrics: Metrics{
			Requests:      requests,
			DeltaRequests: deltaRequests,
			ToolsElided:   toolsElided,
			DeltaMisses:   deltaMisses,
			RawBytes:      raw,
			WireBytes:     wire,
			SavedPct:      saved,
		},
		PrefixCache: c.prefixCache.Stats(),
		ToolsCache:  c.toolsCache.Stats(),
	}
}

func (c *Client) handleDelta(w http.ResponseWriter, r *http.Request) {
	c.requests.Add(1)

	raw, err := httpwire.ReadBody(w, r, c.cfg.MaxRequestBytes)
	if err != nil {
		httpwire.WriteBodyError(w, err)
		return
	}
	decoded, err := delta.Decompress(raw, r.Header.Get("Content-Encoding"), c.cfg.MaxRequestBytes)
	if err != nil {
		httpwire.WriteDecodeError(w, err)
		return
	}
	c.rawBytes.Add(int64(len(decoded)))

	doc, err := delta.ParseDocumentWithLimit(decoded, c.cfg.MaxJSONNodes)
	if err != nil {
		if errors.Is(err, delta.ErrTooManyNodes) {
			httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "request JSON exceeds structural limit")
			return
		}
		httpwire.WriteProblem(w, http.StatusBadRequest, "request body must be a JSON object")
		return
	}
	state := &attemptState{
		client:      c,
		doc:         doc,
		matchedIdx:  -1,
		baseHeaders: sanitizeDeltaRequestHeaders(r.Header),
	}
	if doc.Has("messages") {
		rawMsgs, _ := doc.Get("messages")
		msgs, err := delta.SplitArrayWithLimit(rawMsgs, c.cfg.MaxJSONNodes)
		if err != nil {
			if errors.Is(err, delta.ErrTooManyNodes) {
				httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "request JSON exceeds structural limit")
				return
			}
			httpwire.WriteProblem(w, http.StatusBadRequest, "messages must be a JSON array")
			return
		}
		if len(msgs) > c.cfg.MaxMessages {
			httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "messages array exceeds limit")
			return
		}
		chain, err := delta.PrefixChainWithLimit(msgs, "", c.cfg.MaxJSONNodes)
		if err != nil {
			if errors.Is(err, delta.ErrTooManyNodes) {
				httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "request JSON exceeds structural limit")
				return
			}
			httpwire.WriteProblem(w, http.StatusBadRequest, "invalid message JSON")
			return
		}
		state.msgs = msgs
		state.chain = chain
	}
	if rawTools, ok := doc.Get("tools"); ok && !delta.IsNull(rawTools) {
		id, err := delta.ToolsHashWithLimit(rawTools, c.cfg.MaxJSONNodes)
		if err != nil {
			if errors.Is(err, delta.ErrTooManyNodes) {
				httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "request JSON exceeds structural limit")
				return
			}
			httpwire.WriteProblem(w, http.StatusBadRequest, "invalid tools JSON")
			return
		}
		state.hasTools = true
		state.toolsID = id
	}
	for i := len(state.chain) - 1; i >= 0; i-- {
		if _, ok := c.prefixCache.Get(state.chain[i]); ok {
			state.matchedIdx = i
			break
		}
	}
	if state.hasTools {
		if _, ok := c.toolsCache.Get(state.toolsID); ok {
			state.elideTools = true
		}
	}
	if state.matchedIdx >= 0 {
		c.deltaRequests.Add(1)
	}
	if state.elideTools {
		c.toolsElided.Add(1)
	}

	ctx := context.WithValue(r.Context(), attemptContextKey{}, state)
	outReq, err := state.initialRequest(r, ctx)
	if err != nil {
		c.logger.Error("encode delta request", "error", err)
		httpwire.WriteProblem(w, http.StatusInternalServerError, "failed to encode request")
		return
	}
	c.proxy.ServeHTTP(w, outReq)
}

func sanitizeDeltaRequestHeaders(in http.Header) http.Header {
	h := in.Clone()
	httpwire.RemoveHopByHop(h)
	httpwire.StripDeltaHeaders(h)
	for _, name := range []string{
		"Host",
		"Content-Length",
		"Content-Encoding",
		"Expect",
		"Content-MD5",
		"Digest",
		"Content-Digest",
	} {
		h.Del(name)
	}
	return h
}

type attemptContextKey struct{}

type attemptState struct {
	client      *Client
	doc         *delta.Document
	msgs        [][]byte
	chain       []string
	hasTools    bool
	toolsID     string
	baseHeaders http.Header

	matchedIdx int
	elideTools bool
	retried    bool
}

type attemptPayload struct {
	wire         []byte
	encoding     string
	prefixHeader string
	toolsHeader  string
}

func (s *attemptState) buildBody(prefixIdx int, elide bool) (attemptPayload, error) {
	out := s.doc.Clone()
	var p attemptPayload
	if prefixIdx >= 0 && prefixIdx < len(s.chain) {
		p.prefixHeader = s.chain[prefixIdx]
		suffix := s.msgs[prefixIdx+1:]
		if err := out.Set("messages", delta.JoinArray(suffix)); err != nil {
			return p, err
		}
	}
	if elide && s.hasTools {
		p.toolsHeader = s.toolsID
		out.Delete("tools")
	}
	wire, enc, err := delta.Compress(out.Bytes(), s.client.cfg.CompressionLevel)
	if err != nil {
		return p, err
	}
	p.wire = wire
	p.encoding = enc
	s.client.wireBytes.Add(int64(len(wire)))
	return p, nil
}

func applyAttemptHeaders(h http.Header, p attemptPayload) {
	httpwire.StripDeltaHeaders(h)
	h.Del("Content-Length")
	h.Del("Expect")
	h.Set(delta.HeaderVersion, delta.ProtocolVersion)
	h.Set("Content-Type", "application/json")
	h.Set("Content-Encoding", p.encoding)
	if p.prefixHeader != "" {
		h.Set(delta.HeaderPrefixID, p.prefixHeader)
	}
	if p.toolsHeader != "" {
		h.Set(delta.HeaderToolsID, p.toolsHeader)
	}
}

func (s *attemptState) initialRequest(r *http.Request, ctx context.Context) (*http.Request, error) {
	p, err := s.buildBody(s.matchedIdx, s.elideTools)
	if err != nil {
		return nil, err
	}
	outReq := r.Clone(ctx)
	outReq.Method = http.MethodPost
	outReq.URL = &url.URL{Path: s.client.cfg.Endpoint, RawQuery: r.URL.RawQuery}
	hdrs := s.baseHeaders.Clone()
	applyAttemptHeaders(hdrs, p)
	outReq.Header = hdrs
	outReq.Body = io.NopCloser(bytes.NewReader(p.wire))
	outReq.ContentLength = int64(len(p.wire))
	outReq.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(p.wire)), nil
	}
	outReq.TransferEncoding = nil
	outReq.Trailer = nil
	return outReq, nil
}

func (s *attemptState) retryRequest(orig *http.Request, p attemptPayload) *http.Request {
	retry := orig.Clone(orig.Context())
	retry.Body = io.NopCloser(bytes.NewReader(p.wire))
	retry.ContentLength = int64(len(p.wire))
	retry.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(p.wire)), nil
	}
	retry.TransferEncoding = nil
	retry.Trailer = nil
	hdrs := orig.Header.Clone()
	applyAttemptHeaders(hdrs, p)
	retry.Header = hdrs
	return retry
}

type attemptTransport struct {
	base   http.RoundTripper
	client *Client
}

func (t *attemptTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	state, _ := req.Context().Value(attemptContextKey{}).(*attemptState)
	if state == nil {
		return resp, nil
	}
	if resp.StatusCode == http.StatusConflict && !state.retried {
		if miss := resp.Header.Get(delta.HeaderMiss); miss != "" {
			state.retried = true
			t.client.deltaMisses.Add(1)
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			parts := make(map[string]bool)
			for _, p := range strings.Split(miss, ",") {
				parts[strings.TrimSpace(p)] = true
			}
			if parts[delta.MissPrefix] {
				for _, id := range state.chain {
					t.client.prefixCache.Delete(id)
				}
				state.matchedIdx = -1
			}
			if parts[delta.MissTools] && state.hasTools {
				t.client.toolsCache.Delete(state.toolsID)
				state.elideTools = false
			}
			payload, err := state.buildBody(state.matchedIdx, state.elideTools)
			if err != nil {
				return nil, err
			}
			retryReq := state.retryRequest(req, payload)
			resp, err = t.base.RoundTrip(retryReq)
			if err != nil {
				return nil, err
			}
		}
	}
	if resp.StatusCode < http.StatusBadRequest {
		t.client.markKnown(state, resp.Header)
	}
	return resp, nil
}

func (c *Client) markKnown(state *attemptState, h http.Header) {
	if len(state.chain) > 0 && h.Get(delta.HeaderAckPrefix) == state.chain[len(state.chain)-1] {
		for _, id := range state.chain {
			c.prefixCache.Put(id, struct{}{}, knownEntryBytes)
		}
	}
	if state.hasTools && h.Get(delta.HeaderAckTools) == state.toolsID {
		c.toolsCache.Put(state.toolsID, struct{}{}, knownEntryBytes)
	}
}

package server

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
	defaultEndpoint          = defaults.Endpoint
	defaultMaxRequestBytes   = defaults.MaxRequestBytes
	defaultMessageCacheScale = defaults.DefaultMessageCacheScale
	defaultToolsCacheScale   = defaults.DefaultToolsCacheScale
	defaultMaxMessages       = defaults.MaxMessages
	defaultMaxJSONNodes      = defaults.MaxJSONNodes

	cacheEntryOverhead int64 = 128 // key/entry overhead estimate (see README)
)

// Config configures a Server.
//
// Zero values select documented defaults. CacheTTL and
// UpstreamResponseHeaderTimeout zero values mean no expiry and no timeout,
// matching delta.Cache and net/http defaults respectively.
type Config struct {
	// Upstream is the base URL of the backend service. Required. Userinfo is
	// applied as HTTP Basic authorization when no Authorization header is set.
	Upstream string
	// Endpoint is the JSON chat endpoint that participates in delta
	// reconstruction. Defaults to /v1/chat/completions.
	Endpoint string
	// MaxRequestBytes bounds delta-endpoint request bodies, decompressed
	// payloads, and reconstructed payloads. Other paths are streamed without
	// this limit. Defaults to 64 MiB.
	MaxRequestBytes int64
	// MaxMessages bounds messages array length and prefix reconstruction.
	// Defaults to 10000.
	MaxMessages int
	// MaxJSONNodes bounds JSON structural complexity per parsed value.
	// Defaults to 200000.
	MaxJSONNodes int
	// MessageCacheBytes and ToolsCacheBytes bound the server caches.
	// Defaults are 4x and 2x MaxRequestBytes.
	MessageCacheBytes int64
	ToolsCacheBytes   int64
	// CacheTTL is the sliding expiration for cache entries. Zero disables
	// expiration and relies on byte budgets for eviction.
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
	DeltaHits     int64   `json:"delta_hits"`
	DeltaMisses   int64   `json:"delta_misses"`
	ToolsHits     int64   `json:"tools_hits"`
	WireInBytes   int64   `json:"wire_in_bytes"`
	ExpandedBytes int64   `json:"expanded_bytes"`
	WireSavedPct  float64 `json:"wire_saved_pct"`
}

// Stats is a point-in-time snapshot exposed at GET /delta/stats.
type Stats struct {
	Upstream     string           `json:"upstream"`
	Metrics      Metrics          `json:"metrics"`
	MessageCache delta.CacheStats `json:"message_cache"`
	ToolsCache   delta.CacheStats `json:"tools_cache"`
}

type messageNode struct {
	parent string
	raw    []byte
}

type ackContextKey struct{}

type ackInfo struct {
	prefix string
	tools  string
}

// Server is an http.Handler implementing the server side of delta-proxy.
type Server struct {
	cfg          Config
	upstream     *url.URL
	upstreamText string
	proxy        *httputil.ReverseProxy

	messageCache *delta.Cache[messageNode]
	toolsCache   *delta.Cache[[]byte]

	requests      atomic.Int64
	deltaHits     atomic.Int64
	deltaMisses   atomic.Int64
	toolsHits     atomic.Int64
	wireInBytes   atomic.Int64
	expandedBytes atomic.Int64
}

// New validates cfg and returns a Server.
func New(cfg Config) (*Server, error) {
	upstream, err := httpwire.ValidateUpstream(cfg.Upstream)
	if err != nil {
		return nil, fmt.Errorf("server: %w", err)
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = defaultEndpoint
	}
	if err := httpwire.ValidateEndpoint(cfg.Endpoint); err != nil {
		return nil, fmt.Errorf("server: %w", err)
	}
	if cfg.MaxRequestBytes < 0 || cfg.MaxMessages < 0 || cfg.MaxJSONNodes < 0 ||
		cfg.MessageCacheBytes < 0 || cfg.ToolsCacheBytes < 0 ||
		cfg.CacheTTL < 0 || cfg.UpstreamResponseHeaderTimeout < 0 {
		return nil, errors.New("server: numeric configuration values must not be negative")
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
	if cfg.MessageCacheBytes == 0 {
		if cfg.MaxRequestBytes > math.MaxInt64/defaultMessageCacheScale {
			return nil, errors.New("server: max-request-bytes overflows derived message cache size")
		}
		cfg.MessageCacheBytes = defaultMessageCacheScale * cfg.MaxRequestBytes
	}
	if cfg.ToolsCacheBytes == 0 {
		if cfg.MaxRequestBytes > math.MaxInt64/defaultToolsCacheScale {
			return nil, errors.New("server: max-request-bytes overflows derived tools cache size")
		}
		cfg.ToolsCacheBytes = defaultToolsCacheScale * cfg.MaxRequestBytes
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	transport := cfg.Transport
	if transport == nil {
		transport = httpwire.NewTransport(cfg.UpstreamResponseHeaderTimeout)
	}

	s := &Server{
		cfg:          cfg,
		upstream:     upstream,
		upstreamText: httpwire.DisplayURL(upstream),
		messageCache: delta.NewCache[messageNode](cfg.MessageCacheBytes, cfg.CacheTTL),
		toolsCache:   delta.NewCache[[]byte](cfg.ToolsCacheBytes, cfg.CacheTTL),
	}
	s.proxy = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			httpwire.RewriteProxy(pr, upstream, true, cfg.TrustForwardedHeaders)
		},
		ModifyResponse: func(resp *http.Response) error {
			if resp.Header != nil {
				httpwire.StripDeltaHeaders(resp.Header)
			}
			if resp.Request == nil {
				return nil
			}
			ack, ok := resp.Request.Context().Value(ackContextKey{}).(ackInfo)
			if !ok || (ack.prefix == "" && ack.tools == "") {
				return nil
			}
			if resp.Header == nil {
				resp.Header = make(http.Header)
			}
			if ack.prefix != "" {
				resp.Header.Set(delta.HeaderAckPrefix, ack.prefix)
			}
			if ack.tools != "" {
				resp.Header.Set(delta.HeaderAckTools, ack.tools)
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() == nil {
				cfg.Logger.Error("upstream request failed", "method", r.Method, "path", r.URL.Path, "error", err)
			}
			httpwire.WriteProblem(w, http.StatusBadGateway, "upstream request failed")
		},
		Transport: transport,
		ErrorLog:  slog.NewLogLogger(cfg.Logger.Handler(), slog.LevelError),
	}
	return s, nil
}

// CloseIdleConnections releases idle upstream connections.
func (s *Server) CloseIdleConnections() {
	if tr, ok := s.proxy.Transport.(interface{ CloseIdleConnections() }); ok {
		tr.CloseIdleConnections()
	}
}

// ServeHTTP routes requests between control endpoints and the upstream proxy.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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
			httpwire.WriteJSON(w, http.StatusOK, s.Stats())
		})
	case httpwire.PathFlush:
		httpwire.HandleMethod(w, r, http.MethodPost, func(w http.ResponseWriter) {
			s.messageCache.Clear()
			s.toolsCache.Clear()
			httpwire.WriteJSON(w, http.StatusOK, map[string]string{"status": "flushed"})
		})
	case s.cfg.Endpoint:
		httpwire.HandleMethod(w, r, http.MethodPost, func(w http.ResponseWriter) {
			s.handleDelta(w, r)
		})
	default:
		if r.URL.Path == "/delta" || strings.HasPrefix(r.URL.Path, httpwire.DeltaPrefix) {
			httpwire.WriteProblem(w, http.StatusNotFound, "unknown control endpoint")
			return
		}
		s.proxy.ServeHTTP(w, r)
	}
}

// Stats returns a point-in-time metrics and cache snapshot.
func (s *Server) Stats() Stats {
	requests := s.requests.Load()
	deltaHits := s.deltaHits.Load()
	deltaMisses := s.deltaMisses.Load()
	toolsHits := s.toolsHits.Load()
	wire := s.wireInBytes.Load()
	expanded := s.expandedBytes.Load()

	saved := 0.0
	if expanded > 0 {
		saved = math.Round((1.0-float64(wire)/float64(expanded))*10000) / 100
	}
	return Stats{
		Upstream: s.upstreamText,
		Metrics: Metrics{
			Requests:      requests,
			DeltaHits:     deltaHits,
			DeltaMisses:   deltaMisses,
			ToolsHits:     toolsHits,
			WireInBytes:   wire,
			ExpandedBytes: expanded,
			WireSavedPct:  saved,
		},
		MessageCache: s.messageCache.Stats(),
		ToolsCache:   s.toolsCache.Stats(),
	}
}

func (s *Server) handleDelta(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)

	raw, err := httpwire.ReadBody(w, r, s.cfg.MaxRequestBytes)
	if err != nil {
		httpwire.WriteBodyError(w, err)
		return
	}
	s.wireInBytes.Add(int64(len(raw)))

	decoded, err := delta.Decompress(raw, r.Header.Get("Content-Encoding"), s.cfg.MaxRequestBytes)
	if err != nil {
		httpwire.WriteDecodeError(w, err)
		return
	}
	doc, err := delta.ParseDocumentWithLimit(decoded, s.cfg.MaxJSONNodes)
	if err != nil {
		if errors.Is(err, delta.ErrTooManyNodes) {
			httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "request JSON exceeds structural limit")
			return
		}
		httpwire.WriteProblem(w, http.StatusBadRequest, "request body must be a JSON object")
		return
	}

	if version := r.Header.Get(delta.HeaderVersion); version != "" && version != delta.ProtocolVersion {
		httpwire.WriteProblem(w, http.StatusBadRequest, "unsupported delta protocol version")
		return
	}
	prefixID := r.Header.Get(delta.HeaderPrefixID)
	toolsID := r.Header.Get(delta.HeaderToolsID)
	if prefixID != "" && !delta.ValidID(prefixID) {
		httpwire.WriteProblem(w, http.StatusBadRequest, "invalid prefix identifier")
		return
	}
	if toolsID != "" && !delta.ValidID(toolsID) {
		httpwire.WriteProblem(w, http.StatusBadRequest, "invalid tools identifier")
		return
	}

	var deltaMsgs [][]byte
	hasMessages := doc.Has("messages")
	if hasMessages {
		rawMsgs, _ := doc.Get("messages")
		deltaMsgs, err = delta.SplitArrayWithLimit(rawMsgs, s.cfg.MaxJSONNodes)
		if err != nil {
			if errors.Is(err, delta.ErrTooManyNodes) {
				httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "request JSON exceeds structural limit")
				return
			}
			httpwire.WriteProblem(w, http.StatusBadRequest, "messages must be a JSON array")
			return
		}
		if len(deltaMsgs) > s.cfg.MaxMessages {
			httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "messages array exceeds limit")
			return
		}
	}

	var missing []string
	var prefixMsgs [][]byte
	var prefixIDs []string
	if prefixID != "" {
		reconstructed, ids, ok, tooLarge := s.reconstructPrefix(prefixID)
		switch {
		case tooLarge:
			httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "reconstructed conversation exceeds limits")
			return
		case !ok:
			missing = append(missing, delta.MissPrefix)
		default:
			prefixMsgs = reconstructed
			prefixIDs = ids
		}
	}
	restoredTools := false
	if toolsID != "" && !doc.Has("tools") {
		cached, ok := s.toolsCache.Get(toolsID)
		if !ok {
			missing = append(missing, delta.MissTools)
		} else {
			s.toolsHits.Add(1)
			if err := doc.Set("tools", cached); err != nil {
				httpwire.WriteProblem(w, http.StatusInternalServerError, "internal error")
				return
			}
			restoredTools = true
		}
	}
	if len(missing) > 0 {
		s.deltaMisses.Add(1)
		w.Header().Set(delta.HeaderMiss, strings.Join(missing, ","))
		httpwire.WriteProblem(w, http.StatusConflict, "delta cache miss; resend full payload")
		return
	}

	var fullMsgs [][]byte
	if hasMessages || prefixID != "" {
		if prefixID != "" {
			if len(prefixMsgs)+len(deltaMsgs) > s.cfg.MaxMessages {
				httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "messages array exceeds limit")
				return
			}
			fullMsgs = append(prefixMsgs, deltaMsgs...)
			if rawArraySize(fullMsgs) > s.cfg.MaxRequestBytes {
				httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "reconstructed request body too large")
				return
			}
			s.deltaHits.Add(1)
			if err := doc.Set("messages", delta.JoinArray(fullMsgs)); err != nil {
				httpwire.WriteProblem(w, http.StatusInternalServerError, "internal error")
				return
			}
		} else {
			fullMsgs = deltaMsgs
		}
	}

	outBytes := doc.Bytes()
	if int64(len(outBytes)) > s.cfg.MaxRequestBytes {
		httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "reconstructed request body too large")
		return
	}
	s.expandedBytes.Add(int64(len(outBytes)))

	ackPrefix := ""
	if len(fullMsgs) > 0 {
		ackPrefix, err = s.storeChain(deltaMsgs, prefixID)
		if err != nil {
			if errors.Is(err, delta.ErrTooManyNodes) {
				httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "request JSON exceeds structural limit")
				return
			}
			httpwire.WriteProblem(w, http.StatusBadRequest, "invalid message JSON")
			return
		}
		if ackPrefix != "" && len(prefixIDs) > 0 && !s.messageCache.ContainsAll(prefixIDs) {
			ackPrefix = ""
		}
	}

	ackTools := ""
	if restoredTools {
		ackTools = toolsID
	} else if rawTools, ok := doc.Get("tools"); ok && !delta.IsNull(rawTools) {
		id, err := delta.ToolsHashWithLimit(rawTools, s.cfg.MaxJSONNodes)
		if err != nil {
			if errors.Is(err, delta.ErrTooManyNodes) {
				httpwire.WriteProblem(w, http.StatusRequestEntityTooLarge, "request JSON exceeds structural limit")
				return
			}
			httpwire.WriteProblem(w, http.StatusBadRequest, "invalid tools JSON")
			return
		}
		size := int64(len(rawTools)) + cacheEntryOverhead
		if size <= s.cfg.ToolsCacheBytes && s.toolsCache.Put(id, bytes.Clone(rawTools), size) {
			ackTools = id
		}
	}

	ctx := context.WithValue(r.Context(), ackContextKey{}, ackInfo{prefix: ackPrefix, tools: ackTools})
	outReq := r.Clone(ctx)
	outReq.Method = http.MethodPost
	outReq.Body = io.NopCloser(bytes.NewReader(outBytes))
	outReq.ContentLength = int64(len(outBytes))
	outReq.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(outBytes)), nil
	}
	outReq.TransferEncoding = nil
	outReq.Trailer = nil
	outReq.Header = r.Header.Clone()
	httpwire.RemoveHopByHop(outReq.Header)
	httpwire.StripDeltaHeaders(outReq.Header)
	outReq.Header.Del("Host")
	outReq.Header.Del("Content-Length")
	outReq.Header.Del("Content-Encoding")
	outReq.Header.Del("Content-MD5")
	outReq.Header.Del("Digest")
	outReq.Header.Del("Content-Digest")
	outReq.Header.Del("Expect")
	outReq.Header.Set("Content-Type", "application/json")

	s.proxy.ServeHTTP(w, outReq)
}

func rawArraySize(elems [][]byte) int64 {
	if len(elems) == 0 {
		return 2
	}
	size := int64(2)
	for _, e := range elems {
		size += int64(len(e)) + 1
	}
	return size
}

func (s *Server) reconstructPrefix(prefixID string) ([][]byte, []string, bool, bool) {
	revMsgs := make([][]byte, 0, 8)
	revIDs := make([]string, 0, 8)
	cur := prefixID
	count := 0
	total := int64(0)
	for cur != "" {
		node, ok := s.messageCache.Get(cur)
		if !ok {
			return nil, nil, false, false
		}
		count++
		if count > s.cfg.MaxMessages {
			return nil, nil, false, true
		}
		total += int64(len(node.raw)) + 1
		if total > s.cfg.MaxRequestBytes {
			return nil, nil, false, true
		}
		revMsgs = append(revMsgs, node.raw)
		revIDs = append(revIDs, cur)
		cur = node.parent
	}
	for i, j := 0, len(revMsgs)-1; i < j; i, j = i+1, j-1 {
		revMsgs[i], revMsgs[j] = revMsgs[j], revMsgs[i]
		revIDs[i], revIDs[j] = revIDs[j], revIDs[i]
	}
	if !s.messageCache.ContainsAll(revIDs) {
		return nil, nil, false, false
	}
	return revMsgs, revIDs, true, false
}

func (s *Server) storeChain(messages [][]byte, parent string) (string, error) {
	if len(messages) == 0 {
		return parent, nil
	}
	chain, err := delta.PrefixChainWithLimit(messages, parent, s.cfg.MaxJSONNodes)
	if err != nil {
		return "", err
	}
	total := int64(0)
	sizes := make([]int64, len(chain))
	prev := parent
	for i, id := range chain {
		size := int64(len(messages[i])+len(prev)) + cacheEntryOverhead
		sizes[i] = size
		total += size
		prev = id
	}
	if total > s.cfg.MessageCacheBytes {
		return "", nil
	}
	prev = parent
	for i, id := range chain {
		if !s.messageCache.Put(id, messageNode{parent: prev, raw: bytes.Clone(messages[i])}, sizes[i]) {
			return "", nil
		}
		prev = id
	}
	if !s.messageCache.ContainsAll(chain) {
		return "", nil
	}
	return prev, nil
}

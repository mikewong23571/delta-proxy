// Package httpwire contains HTTP plumbing shared by the proxy client and
// server handlers.
package httpwire

import (
	"bytes"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"github.com/mikewong23571/delta-proxy/delta"
)

// Reserved control endpoint paths.
const (
	PathHealthz = "/healthz"
	PathStats   = "/delta/stats"
	PathFlush   = "/delta/flush"
	DeltaPrefix = "/delta/"
)

// StripDeltaHeaders removes all protocol headers (X-Delta-*) from h.
func StripDeltaHeaders(h http.Header) {
	for k := range h {
		if strings.HasPrefix(strings.ToLower(k), "x-delta-") {
			delete(h, k)
		}
	}
}

// RemoveHopByHop deletes hop-by-hop headers and any header listed in the
// Connection header, following RFC 7230 section 6.1.
func RemoveHopByHop(h http.Header) {
	for _, value := range h.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			if token = strings.TrimSpace(token); token != "" {
				h.Del(token)
			}
		}
	}
	for _, name := range []string{
		"Connection",
		"Proxy-Connection",
		"Keep-Alive",
		"Proxy-Authenticate",
		"Proxy-Authorization",
		"Te",
		"Trailer",
		"Transfer-Encoding",
		"Upgrade",
	} {
		h.Del(name)
	}
}

type problemBody struct {
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail,omitempty"`
}

// WriteJSON writes a JSON response with the given status code. The body is
// marshaled before headers are written.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(buf.Bytes())
}

// WriteProblem writes an RFC 9457 Problem Details JSON response.
func WriteProblem(w http.ResponseWriter, status int, detail string) {
	title := http.StatusText(status)
	if title == "" {
		title = "Error"
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(problemBody{Title: title, Status: status, Detail: detail})
}

// ReadBody reads the request body, enforcing limit when positive.
func ReadBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	if limit > 0 {
		r.Body = http.MaxBytesReader(w, r.Body, limit)
	}
	return io.ReadAll(r.Body)
}

// WriteBodyError maps request body read failures to problem responses.
func WriteBodyError(w http.ResponseWriter, err error) {
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		WriteProblem(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	WriteProblem(w, http.StatusBadRequest, "failed to read request body")
}

// WriteDecodeError maps payload decode failures to problem responses.
func WriteDecodeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, delta.ErrUnsupportedEncoding):
		WriteProblem(w, http.StatusUnsupportedMediaType, "unsupported content encoding")
	case errors.Is(err, delta.ErrPayloadTooLarge):
		WriteProblem(w, http.StatusRequestEntityTooLarge, "request body too large")
	default:
		WriteProblem(w, http.StatusBadRequest, "invalid compressed request body")
	}
}

// NewTransport returns an upstream transport based on Go's DefaultTransport
// with transparent response encoding, a keep-alive pool sized for a
// single-upstream proxy workload, TLS session caching, and an optional
// response-header timeout (zero means no timeout, matching net/http defaults).
func NewTransport(responseHeaderTimeout time.Duration) *http.Transport {
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		tr = base.Clone()
	} else {
		tr = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   30 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			MaxIdleConns:        100,
			IdleConnTimeout:     90 * time.Second,
			ForceAttemptHTTP2:   true,
			TLSHandshakeTimeout: 10 * time.Second,
		}
	}
	tr.ResponseHeaderTimeout = responseHeaderTimeout
	// Preserve upstream Content-Encoding and body bytes for transparent
	// proxying.
	tr.DisableCompression = true
	// A proxy talks to one upstream host; Go's default of two idle
	// connections per host causes handshake churn under concurrent load.
	// 64 idle keep-alive connections per host keeps bursts reusing sockets.
	tr.MaxIdleConnsPerHost = 64
	if tr.TLSClientConfig == nil {
		tr.TLSClientConfig = &tls.Config{
			MinVersion:         tls.VersionTLS12,
			ClientSessionCache: tls.NewLRUClientSessionCache(64),
		}
	} else if tr.TLSClientConfig.ClientSessionCache == nil {
		tr.TLSClientConfig = tr.TLSClientConfig.Clone()
		tr.TLSClientConfig.ClientSessionCache = tls.NewLRUClientSessionCache(64)
	}
	return tr
}

// ValidateEndpoint checks a configurable endpoint path.
func ValidateEndpoint(endpoint string) error {
	if !strings.HasPrefix(endpoint, "/") || endpoint == "/" {
		return fmt.Errorf("endpoint must be a non-root absolute path: %q", endpoint)
	}
	if strings.ContainsAny(endpoint, "?#") {
		return fmt.Errorf("endpoint must not contain a query or fragment: %q", endpoint)
	}
	switch endpoint {
	case PathHealthz, PathStats, PathFlush:
		return fmt.Errorf("endpoint conflicts with reserved path %q", endpoint)
	}
	if strings.HasPrefix(endpoint, DeltaPrefix) {
		return fmt.Errorf("endpoint must not use reserved /delta/ prefix: %q", endpoint)
	}
	return nil
}

// ValidateUpstream parses and validates an upstream base URL. Query strings
// and fragments are rejected rather than silently dropped.
func ValidateUpstream(raw string) (*url.URL, error) {
	if raw == "" {
		return nil, errors.New("upstream URL is required")
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("invalid upstream URL %q", raw)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, fmt.Errorf("upstream URL must not contain a query or fragment: %q", raw)
	}
	return u, nil
}

// DisplayURL returns a loggable URL without userinfo, query, or fragment.
func DisplayURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	out := *u
	out.User = nil
	out.RawQuery = ""
	out.ForceQuery = false
	out.Fragment = ""
	return out.String()
}

// RedactURL strips credentials, query, and fragment from a raw URL string for
// logging and stats. Unparseable input is returned unchanged.
func RedactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	return DisplayURL(u)
}

// ValidateRequestPath rejects ambiguous dot segments and encoded path
// separators so routing and forwarding interpret paths identically.
func ValidateRequestPath(u *url.URL) error {
	if u == nil {
		return errors.New("missing path")
	}
	escaped := strings.ToLower(u.EscapedPath())
	if strings.Contains(escaped, "%2f") || strings.Contains(escaped, "%5c") {
		return errors.New("encoded path separator is not allowed")
	}
	for _, seg := range strings.Split(u.Path, "/") {
		if seg == "." || seg == ".." {
			return errors.New("dot path segments are not allowed")
		}
	}
	return nil
}

// RewriteProxy applies standard reverse-proxy URL, forwarding, and upstream
// basic-auth handling. Existing X-Forwarded-Host/Proto values from a trusted
// upstream proxy chain are preserved; X-Forwarded-For is appended.
func RewriteProxy(pr *httputil.ProxyRequest, upstream *url.URL, stripDeltaHeaders, trustForwardedHeaders bool) {
	var priorXFF []string
	var hasXFF bool
	var priorXFH, priorXFP string
	if trustForwardedHeaders {
		priorXFF, hasXFF = pr.In.Header["X-Forwarded-For"]
		priorXFH = pr.In.Header.Get("X-Forwarded-Host")
		priorXFP = pr.In.Header.Get("X-Forwarded-Proto")
	}
	pr.SetURL(upstream)
	if upstream.User != nil && pr.Out.Header.Get("Authorization") == "" {
		password, _ := upstream.User.Password()
		token := base64.StdEncoding.EncodeToString([]byte(upstream.User.Username() + ":" + password))
		pr.Out.Header.Set("Authorization", "Basic "+token)
	}
	if hasXFF {
		pr.Out.Header["X-Forwarded-For"] = append([]string(nil), priorXFF...)
	}
	pr.SetXForwarded()
	if priorXFH != "" {
		pr.Out.Header.Set("X-Forwarded-Host", priorXFH)
	}
	if priorXFP != "" {
		pr.Out.Header.Set("X-Forwarded-Proto", priorXFP)
	}
	if stripDeltaHeaders {
		StripDeltaHeaders(pr.Out.Header)
	}
}

// HandleMethod dispatches control endpoints that allow GET (plus HEAD) or a
// single explicit method, returning RFC 9457 method-not-allowed responses.
func HandleMethod(w http.ResponseWriter, r *http.Request, method string, fn func(http.ResponseWriter)) {
	if method == http.MethodGet {
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			fn(w)
			return
		}
		w.Header().Set("Allow", "GET, HEAD")
	} else {
		if r.Method == method {
			fn(w)
			return
		}
		w.Header().Set("Allow", method)
	}
	WriteProblem(w, http.StatusMethodNotAllowed, "method not allowed")
}

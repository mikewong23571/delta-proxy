// Command delta-client runs the client side of delta-proxy.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/mikewong23571/delta-proxy/client"
	"github.com/mikewong23571/delta-proxy/internal/defaults"
	"github.com/mikewong23571/delta-proxy/internal/httpserve"
	"github.com/mikewong23571/delta-proxy/internal/httpwire"
	"github.com/mikewong23571/delta-proxy/internal/tlsutil"
)

func normalizeUpstream(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("upstream is required (https:// host:port or host:port)")
	}
	value := raw
	if !strings.Contains(value, "://") {
		value = "https://" + value
	}
	u, err := url.Parse(value)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return "", fmt.Errorf("upstream must be an https:// URL or host:port (plain HTTP is not supported)")
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", fmt.Errorf("upstream must not contain a query or fragment")
	}
	return u.String(), nil
}

func main() {
	fs := flag.NewFlagSet("delta-client", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:8081", "local HTTP listen address for callers")
	upstream := fs.String("upstream", "", "delta-proxy server HTTPS URL or host:port (required; plain HTTP is rejected)")
	endpoint := fs.String("endpoint", defaults.Endpoint, "JSON endpoint that participates in delta compression")
	maxRequestBytes := fs.Int64("max-request-bytes", defaults.MaxRequestBytes, "maximum delta-endpoint request and decompressed payload size in bytes")
	maxMessages := fs.Int("max-messages", defaults.MaxMessages, "maximum messages array length")
	maxJSONNodes := fs.Int("max-json-nodes", defaults.MaxJSONNodes, "maximum JSON structural nodes per parsed value")
	compressionLevel := fs.Int("compression-level", defaults.CompressionLevel, "zstd compression level (1-22; 3 is zstd default; high levels use more memory)")
	prefixCacheBytes := fs.Int64("prefix-cache-bytes", defaults.PrefixCacheBytes, "known prefix identifier cache byte budget")
	toolsCacheBytes := fs.Int64("tools-cache-bytes", defaults.ToolsCacheBytes, "known tools identifier cache byte budget")
	cacheTTL := fs.Duration("cache-ttl", 0, "known identifier sliding TTL (0 disables expiry)")
	responseHeaderTimeout := fs.Duration("upstream-response-header-timeout", 0, "timeout waiting for upstream response headers (0 uses net/http default: no timeout)")
	readHeaderTimeout := fs.Duration("read-header-timeout", defaults.ReadHeaderTimeout, "maximum duration for reading request headers")
	readTimeout := fs.Duration("read-timeout", 0, "maximum duration for reading the entire request (0 = no timeout)")
	writeTimeout := fs.Duration("write-timeout", 0, "maximum duration for writing the response (0 = no timeout; long streams need 0)")
	idleTimeout := fs.Duration("idle-timeout", defaults.IdleTimeout, "maximum idle keep-alive duration")
	shutdownTimeout := fs.Duration("shutdown-timeout", defaults.ShutdownTimeout, "graceful shutdown timeout")
	trustForwarded := fs.Bool("trust-forwarded-headers", false, "preserve incoming X-Forwarded-For/Host/Proto chain (enable only behind a trusted proxy)")
	clientCert := fs.String("client-cert", "", "client certificate file for mutual TLS to the delta server")
	clientKey := fs.String("client-key", "", "client private key file for mutual TLS to the delta server")
	serverCA := fs.String("server-ca", "", "CA bundle for strict server certificate verification (disables delta-server self-signed fallback)")
	serverName := fs.String("server-name", "", "verification/SNI name override for formal certificates (default: upstream host)")
	insecureSkipVerify := fs.Bool("tls-insecure-skip-verify", false, "accept any HTTPS server certificate (encryption without server authentication)")
	_ = fs.Parse(os.Args[1:])

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	upstreamValue, err := normalizeUpstream(*upstream)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	u, _ := url.Parse(upstreamValue)
	verifyName := *serverName
	if verifyName == "" {
		verifyName = u.Hostname()
	}
	tlsCfg, err := tlsutil.ClientConfig(tlsutil.ClientOptions{
		CertFile:           *clientCert,
		KeyFile:            *clientKey,
		CAFile:             *serverCA,
		ServerName:         verifyName,
		InsecureSkipVerify: *insecureSkipVerify,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if *shutdownTimeout <= 0 || *readHeaderTimeout <= 0 || *idleTimeout <= 0 ||
		*readTimeout < 0 || *writeTimeout < 0 {
		fmt.Fprintln(os.Stderr, "timeout flags must be positive (or zero for read/write timeouts)")
		os.Exit(2)
	}
	var transport http.RoundTripper
	if tlsCfg != nil {
		tr := httpwire.NewTransport(*responseHeaderTimeout)
		tr.TLSClientConfig = tlsCfg
		transport = tr
	}
	upstreamURL := u.String()
	cli, err := client.New(client.Config{
		Upstream:                      upstreamURL,
		Endpoint:                      *endpoint,
		MaxRequestBytes:               *maxRequestBytes,
		MaxMessages:                   *maxMessages,
		MaxJSONNodes:                  *maxJSONNodes,
		CompressionLevel:              *compressionLevel,
		PrefixCacheBytes:              *prefixCacheBytes,
		ToolsCacheBytes:               *toolsCacheBytes,
		CacheTTL:                      *cacheTTL,
		UpstreamResponseHeaderTimeout: *responseHeaderTimeout,
		Transport:                     transport,
		TrustForwardedHeaders:         *trustForwarded,
		Logger:                        logger,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	logger.Info("listening",
		"addr", *listen,
		"upstream", httpwire.RedactURL(upstreamURL),
		"endpoint", *endpoint,
		"tls", tlsCfg != nil,
		"mtls", tlsCfg != nil && *clientCert != "",
		"tls_self_signed_fallback", *serverCA == "" && !*insecureSkipVerify,
		"tls_insecure_skip_verify", *insecureSkipVerify,
	)
	if *insecureSkipVerify {
		logger.Warn("TLS server verification disabled: encryption without server authentication")
	}
	if err := httpserve.Serve(ctx, httpserve.Options{
		Listen:            *listen,
		Handler:           cli,
		ReadHeaderTimeout: *readHeaderTimeout,
		ReadTimeout:       *readTimeout,
		WriteTimeout:      *writeTimeout,
		IdleTimeout:       *idleTimeout,
		ShutdownTimeout:   *shutdownTimeout,
		Logger:            logger,
	}); err != nil {
		logger.Error("server failed", "error", err)
		os.Exit(1)
	}
	cli.CloseIdleConnections()
	logger.Info("shutdown complete")
}

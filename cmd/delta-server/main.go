// Command delta-server runs the server side of delta-proxy.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/mikewong23571/delta-proxy/internal/defaults"
	"github.com/mikewong23571/delta-proxy/internal/httpserve"
	"github.com/mikewong23571/delta-proxy/internal/httpwire"
	"github.com/mikewong23571/delta-proxy/internal/tlsutil"
	"github.com/mikewong23571/delta-proxy/server"
)

func main() {
	fs := flag.NewFlagSet("delta-server", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:8443", "HTTPS listen address")
	upstream := fs.String("upstream", "", "upstream base URL (required; no query or fragment)")
	endpoint := fs.String("endpoint", defaults.Endpoint, "JSON endpoint that participates in delta reconstruction")
	maxRequestBytes := fs.Int64("max-request-bytes", defaults.MaxRequestBytes, "maximum delta-endpoint request, decompressed, and reconstructed payload size in bytes")
	maxMessages := fs.Int("max-messages", defaults.MaxMessages, "maximum messages array length and prefix reconstruction depth")
	maxJSONNodes := fs.Int("max-json-nodes", defaults.MaxJSONNodes, "maximum JSON structural nodes per parsed value")
	messageCacheBytes := fs.Int64("message-cache-bytes", 0, "message cache byte budget (0 derives 4x --max-request-bytes)")
	toolsCacheBytes := fs.Int64("tools-cache-bytes", 0, "tools cache byte budget (0 derives 2x --max-request-bytes)")
	cacheTTL := fs.Duration("cache-ttl", 0, "cache entry sliding TTL (0 disables expiry)")
	responseHeaderTimeout := fs.Duration("upstream-response-header-timeout", 0, "timeout waiting for upstream response headers (0 uses net/http default: no timeout)")
	readHeaderTimeout := fs.Duration("read-header-timeout", defaults.ReadHeaderTimeout, "maximum duration for reading request headers")
	readTimeout := fs.Duration("read-timeout", 0, "maximum duration for reading the entire request (0 = no timeout)")
	writeTimeout := fs.Duration("write-timeout", 0, "maximum duration for writing the response (0 = no timeout; long streams need 0)")
	idleTimeout := fs.Duration("idle-timeout", defaults.IdleTimeout, "maximum idle keep-alive duration")
	shutdownTimeout := fs.Duration("shutdown-timeout", defaults.ShutdownTimeout, "graceful shutdown timeout")
	trustForwarded := fs.Bool("trust-forwarded-headers", false, "preserve incoming X-Forwarded-For/Host/Proto chain (enable only behind a trusted proxy)")
	tlsCert := fs.String("tls-cert", "", "TLS certificate file for the listen socket (default: in-memory self-signed delta-server certificate)")
	tlsKey := fs.String("tls-key", "", "TLS private key file for the listen socket")
	tlsClientCA := fs.String("tls-client-ca", "", "CA bundle for requiring and verifying client certificates (mutual TLS)")
	_ = fs.Parse(os.Args[1:])

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	tlsCfg, err := tlsutil.ServerConfig(tlsutil.ServerOptions{
		CertFile:     *tlsCert,
		KeyFile:      *tlsKey,
		ClientCAFile: *tlsClientCA,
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
	srv, err := server.New(server.Config{
		Upstream:                      *upstream,
		Endpoint:                      *endpoint,
		MaxRequestBytes:               *maxRequestBytes,
		MaxMessages:                   *maxMessages,
		MaxJSONNodes:                  *maxJSONNodes,
		MessageCacheBytes:             *messageCacheBytes,
		ToolsCacheBytes:               *toolsCacheBytes,
		CacheTTL:                      *cacheTTL,
		UpstreamResponseHeaderTimeout: *responseHeaderTimeout,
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
		"upstream", httpwire.RedactURL(*upstream),
		"endpoint", *endpoint,
		"tls", true,
		"tls_self_signed", *tlsCert == "",
		"mtls", *tlsClientCA != "",
	)
	if err := httpserve.Serve(ctx, httpserve.Options{
		Listen:            *listen,
		Handler:           srv,
		TLSConfig:         tlsCfg,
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
	srv.CloseIdleConnections()
	logger.Info("shutdown complete")
}

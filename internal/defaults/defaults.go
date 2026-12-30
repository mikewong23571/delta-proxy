// Package defaults holds configuration defaults shared by packages and CLIs.
package defaults

import "time"

const (
	Endpoint              = "/v1/chat/completions"
	MaxRequestBytes int64 = 64 << 20 // ~8x a 1M-token text history; covers multimodal inline images
	MaxMessages           = 10000
	MaxJSONNodes          = 200000

	// DefaultMessageCacheScale is multiplied by MaxRequestBytes.
	// Four max-size multimodal histories or ~64 text-only 1M-token histories.
	DefaultMessageCacheScale int64 = 4
	// DefaultToolsCacheScale is multiplied by MaxRequestBytes so that any
	// single valid tools payload fits with margin.
	DefaultToolsCacheScale int64 = 2

	CompressionLevel int = 3

	PrefixCacheBytes int64 = 16 << 20
	ToolsCacheBytes  int64 = 2 << 20

	ReadHeaderTimeout = 10 * time.Second
	IdleTimeout       = 120 * time.Second
	ShutdownTimeout   = 15 * time.Second
)

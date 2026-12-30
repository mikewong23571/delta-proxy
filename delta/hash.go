package delta

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/mikewong23571/delta-proxy/internal/defaults"
)

const (
	prefixDomain = "delta-proxy/prefix/v2"
	toolsDomain  = "delta-proxy/tools/v2"
)

// ValidID reports whether s is a 64-character lowercase hexadecimal
// identifier as defined by the wire protocol.
func ValidID(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// PrefixChain returns rolling SHA-256 identifiers for raw message values. An
// empty parent starts a new chain. Each message must be valid JSON.
func PrefixChain(messages [][]byte, parent string) ([]string, error) {
	return PrefixChainWithLimit(messages, parent, defaults.MaxJSONNodes)
}

// PrefixChainWithLimit is PrefixChain with a per-value JSON node limit.
func PrefixChainWithLimit(messages [][]byte, parent string, maxNodes int) ([]string, error) {
	limit := maxNodes
	if limit <= 0 {
		limit = defaults.MaxJSONNodes
	}
	prev := []byte(prefixDomain)
	if parent != "" {
		prev = []byte(parent)
	}
	chain := make([]string, 0, len(messages))
	h := sha256.New()
	for _, msg := range messages {
		canonical, err := CanonicalizeWithLimit(msg, limit)
		if err != nil {
			return nil, err
		}
		h.Reset()
		h.Write(prev)
		h.Write([]byte{0})
		h.Write(canonical)
		digest := hex.EncodeToString(h.Sum(nil))
		chain = append(chain, digest)
		prev = []byte(digest)
	}
	return chain, nil
}

// ToolsHash returns the SHA-256 identifier for a raw tools value.
func ToolsHash(raw []byte) (string, error) {
	return ToolsHashWithLimit(raw, defaults.MaxJSONNodes)
}

// ToolsHashWithLimit is ToolsHash with a JSON node limit.
func ToolsHashWithLimit(raw []byte, maxNodes int) (string, error) {
	canonical, err := CanonicalizeWithLimit(raw, maxNodes)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	h.Write([]byte(toolsDomain))
	h.Write([]byte{0})
	h.Write(canonical)
	return hex.EncodeToString(h.Sum(nil)), nil
}

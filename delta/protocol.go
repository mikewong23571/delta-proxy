package delta

// Wire protocol header names and cache-miss tokens exchanged between the
// client proxy and the server proxy.
const (
	HeaderVersion   = "X-Delta-Version"
	HeaderPrefixID  = "X-Delta-Prefix-Id"
	HeaderToolsID   = "X-Delta-Tools-Id"
	HeaderMiss      = "X-Delta-Miss"
	HeaderAckPrefix = "X-Delta-Ack-Prefix"
	HeaderAckTools  = "X-Delta-Ack-Tools"
)

// ProtocolVersion is the current wire protocol version.
const ProtocolVersion = "2"

// Cache miss tokens returned in HeaderMiss.
const (
	MissPrefix = "prefix"
	MissTools  = "tools"
)

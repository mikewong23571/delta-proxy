# delta-proxy

`delta-proxy` is an HTTP delta-compression proxy for JSON chat-completion traffic, including multimodal messages with inline images. Multi-turn clients usually resend the entire `messages` history and `tools` schema on every request. `delta-proxy` sends only the new suffix of `messages`, elides unchanged `tools`, compresses request bodies with zstd, and reconstructs the full JSON in front of an upstream service.

It is implemented in pure Go as two HTTP reverse proxies:

- **`delta-server`** runs in front of an upstream JSON API. It owns in-memory message/tools caches, reconstructs requests, and proxies everything else.
- **`delta-client`** runs next to the caller. It maintains known-identifier caches, converts full requests into deltas, compresses bodies, and recovers from cache misses.

```
caller ──HTTP──▶ delta-client ──delta protocol──▶ delta-server ──HTTP──▶ upstream
```

Generic HTTP behavior (path joining and escaping, hop-by-hop headers, upgrades, trailers, 1xx responses, streaming flush, redirect passthrough, request cancellation) is delegated to `net/http/httputil.ReverseProxy`. The custom code is limited to the delta protocol and its caches. The wire protocol is documented below, so callers can implement it directly instead of running `delta-client`.

## Features

- Rolling SHA-256 identifiers over canonically encoded JSON messages (protocol v2)
- Raw JSON value preservation for untouched fields; only `messages`/`tools` are reconstructed
- Multimodal compatible: inline base64 image data URLs and other message content are preserved verbatim and elided by message-level delta caching
- LRU caches bounded by accounted bytes, with optional sliding TTL
- zstd request compression (default level 3) with a defensive gzip fallback
- Automatic cache-miss recovery using `409 Conflict` and `X-Delta-Miss`
- Transparent reverse proxying of all other paths and methods via `httputil.ReverseProxy`
- RFC 9457 Problem Details (`application/problem+json`) for proxy-generated errors
- HTTPS-only middle link by default: the server auto-generates an in-memory self-signed `delta-server` certificate when no certificate files are configured; formal CA certificates and mutual TLS (mTLS) are supported via standard PEM files
- Structured logs (`log/slog`), graceful shutdown, configurable HTTP timeouts
- No CGO; self-contained static binaries

## Requirements

- Go 1.25 or newer to build from source (the pinned zstd dependency requires Go 1.25)
- Prebuilt binaries have no runtime dependencies

## Quick start

```sh
make build
# or
go build -o bin/delta-server ./cmd/delta-server
go build -o bin/delta-client ./cmd/delta-client
```

Run the server in front of an upstream service, then the client next to the application:

```sh
./bin/delta-server --listen 127.0.0.1:8443 --upstream http://127.0.0.1:9000
./bin/delta-client --listen 127.0.0.1:8081 --upstream 127.0.0.1:8443
```

`delta-server` defaults to HTTPS with an in-memory self-signed `delta-server` certificate; `delta-client` accepts that certificate by default and rejects plain `http://` upstreams.

Send normal requests to the client:

```sh
curl http://127.0.0.1:8081/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"m","messages":[{"role":"user","content":"hello"}]}'
```

Inspect runtime state:

```sh
curl http://127.0.0.1:8081/delta/stats
curl --insecure https://127.0.0.1:8443/delta/stats  # default self-signed delta-server cert; use a CA bundle in production
```

### Docker

```sh
docker build --target server -t delta-server .
docker build --target client -t delta-client .
```

Both images use a distroless static base. Pass flags as container arguments.

## Multimodal payloads

Images and other multimodal parts are ordinary JSON values in `messages` (for example `content` arrays containing `image_url` entries with base64 data URLs, or URLs passed through to the upstream). No image fetching, resizing, transcoding, or base64 decoding is performed.

- The first request carries the full inline image data (counted in base64 size against `--max-request-bytes` and `--max-messages`).
- Subsequent turns that repeat earlier image-bearing messages are sent as deltas; cached image bytes are not retransmitted from `delta-client` to `delta-server`.
- The server caches image-bearing messages as raw bytes (counted against `--message-cache-bytes`) and reconstructs the full history for upstream, because chat APIs expect the complete conversation on each turn.
- zstd compresses base64 payloads; delta elision avoids resending them over the client↔server hop entirely.

Size planning: a 1M-token text history is roughly 4 MiB of JSON. Inline images add base64 size (4/3 of binary size); provider request caps commonly limit inline images to a few megabytes each and multimodal requests to roughly 20 MB of inline data. The 64 MiB default `--max-request-bytes` covers that expanded base64 payload plus a long text history and tool schemas with headroom. Increase it if you proxy larger image sets; payloads above the limit receive `413`.

## Transport security

The middle link (`delta-client` → `delta-server`) always uses HTTPS. The client accepts `--upstream` as `host:port` or `https://host:port`; plain `http://` is rejected. Callers still talk to `delta-client` over its local HTTP listener (default loopback).

### Default behavior (no certificate files)

```sh
./bin/delta-server --listen 0.0.0.0:8443 --upstream http://127.0.0.1:9000
./bin/delta-client --listen 127.0.0.1:8081 --upstream 10.0.0.5:8443
```

- If `--tls-cert`/`--tls-key` are omitted, `delta-server` generates an ECDSA P-256 keypair and self-signed certificate in memory at startup with `CN=delta-server`, DNS SAN `delta-server`, and `serverAuth` EKU. Nothing is written to disk and every restart rotates the key.
- `delta-client` connects with TLS (TLS 1.2 minimum, TLS 1.3 negotiated), verifies the server certificate normally against system roots first, and if that fails accepts only a **self-signed certificate whose CN/SAN is exactly `delta-server`**.
- Any other self-signed certificate is rejected. The client target is `host:port`; because the fallback trusts the `delta-server` identity rather than the hostname/IP, the server can be reached via any configured IP or DNS name.
- `--server-ca` enforces strict CA verification and disables the `delta-server` self-signed fallback. `--server-name` overrides the verification/SNI name. `--tls-insecure-skip-verify` explicitly accepts any certificate.
- Server restart/key rotation requires no client configuration changes.
- Standard TLS session caching (64 entries) and HTTP/2 ALPN are enabled.

### Formal certificates and mutual TLS

```sh
./bin/delta-server --listen 0.0.0.0:8443 --upstream http://127.0.0.1:9000 \
  --tls-cert server.crt --tls-key server.key --tls-client-ca client-ca.crt
./bin/delta-client --listen 127.0.0.1:8081 --upstream https://delta-server.example:8443 \
  --client-cert client.crt --client-key client.key --server-ca ca.crt
```

- `--tls-cert`/`--tls-key` load a formal server certificate (both required together).
- `--tls-client-ca` makes client certificates mandatory (`RequireAndVerifyClientCert`) for the entire listener, including control endpoints.
- On the client, `--server-ca` verifies the server against that CA strictly; omit it to use system roots plus the `delta-server` self-signed fallback.
- Certificates are standard PEM/X.509 and can be issued by OpenSSL, cert-manager, SPIRE/SPIFFE, Vault PKI, step-ca, or an enterprise CA.
- If a service mesh or TLS-terminating proxy (Envoy, Istio, Linkerd, nginx) already handles mTLS, bind the proxies to loopback and let that stack terminate TLS; library users can pass any `Config.Transport`.

### Security boundary

- The default `delta-server` self-signed fallback provides **encryption and forward secrecy, not server identity authentication**. Certificate fields are forgeable: an active man-in-the-middle can mint a self-signed certificate named `delta-server`. Use the default mode only on trusted networks, inside an authenticated tunnel/mesh, or when application-layer authentication is sufficient.
- For protection against active network attackers, use formal CA certificates with `--server-ca` (strict verification), mTLS, or a WireGuard/Noise/service-mesh tunnel.
- The caller → `delta-client` hop and the `delta-server` → upstream hop are separate: keep `delta-client` on loopback or behind TLS termination, and use HTTPS for `--upstream` when that network path is untrusted.
- Without `--tls-client-ca`, HTTPS encrypts the link but does not authenticate clients; control endpoints (`/delta/stats`, `/delta/flush`) remain accessible to any network peer that can reach the listener.

### Why HTTP over TLS instead of a custom encrypted protocol

TLS is transport-layer security and is independent of HTTP: the same handshake/encryption covers HTTP/1.1, HTTP/2 (multiplexing), and streaming SSE without inventing new framing, flow control, or cancellation semantics. Available alternatives for the middle hop:

- **TLS/mTLS over HTTP/1.1 or HTTP/2** (built in above): standard, best compatibility with `httputil.ReverseProxy`.
- **WireGuard/Noise or service-mesh tunnels** (Envoy/Istio/Linkerd): terminate encryption outside the proxy; bind both proxies to loopback.
- **HTTP/3 (QUIC)** uses TLS 1.3 internally but requires an external QUIC stack and gives no meaningful gain for this request/response workload.
- **HTTP body encryption** (JWE/HPKE/AEAD) would require custom per-chunk framing for streaming responses, break transparent proxying for intermediaries, and risks rolling your own streaming crypto; encrypt at the transport layer instead.

## Wire protocol

The default delta endpoint is `/v1/chat/completions` (configurable with `--endpoint`). It expects a JSON object:

- `messages`, if present, must be a JSON array.
- `tools`, if present, may be any JSON value; `null` is treated as absent for caching purposes.
- Other members are forwarded unchanged (member order and raw value bytes preserved).
- There is no field-based streaming switch: responses are streamed by the reverse proxy as upstream bytes arrive.

Any other path or method is proxied transparently, except reserved control paths. Requests with dot path segments (`/./`, `/../`) or encoded path separators (`%2F`, `%5C`) are rejected with `400` so proxy routing and upstream routing interpret paths identically.

### Request headers

| Header | Meaning |
| --- | --- |
| `X-Delta-Version` | Protocol version; current value is `2`. Optional; a mismatched value is rejected with `400`. |
| `X-Delta-Prefix-Id` | 64-character lowercase hex identifier of the last message already cached on the server. The body's `messages` contains only the continuation suffix. |
| `X-Delta-Tools-Id` | 64-character lowercase hex identifier of cached `tools`. If the body omits `tools`, the server restores it. |
| `Content-Encoding` | Optional `zstd` or `gzip` for the request body. `identity` and absent values are accepted. |

Invalid identifier formats and invalid UTF-8 JSON are rejected with `400`.

### Response headers

| Header | Meaning |
| --- | --- |
| `X-Delta-Ack-Prefix` | Identifier of the last message in the reconstructed chain, set when the resulting chain was cached (best effort under concurrent cache pressure; misses self-heal). |
| `X-Delta-Ack-Tools` | Identifier of the `tools` value used, set when that tools value is cached/available. |
| `X-Delta-Miss` | Present on `409 Conflict`; comma-separated tokens `prefix` and/or `tools`. |

Clients only mark identifiers as known when the response status is `< 400` and the corresponding ack header matches what they computed. Both proxies strip all `X-Delta-*` headers from caller-facing requests/responses; `delta-server` also strips upstream-provided `X-Delta-*` headers before setting its own acks.

### Cache miss and recovery

If a referenced prefix or tools identifier is unknown (evicted, expired, or server restarted), the server does not call upstream. It replies `409 Conflict` with `X-Delta-Miss`; the client clears the affected known identifiers and retries once with the full payload. The retry reuses the already rewritten upstream URL and forwarded headers, so query encoding and `X-Forwarded-*` metadata match the first attempt.

### Identifier derivation

Canonical JSON for hashing is compact UTF-8 JSON with:

- object keys sorted ascending by Unicode code point (UTF-8 byte order)
- duplicate object keys resolved last-value-wins
- string values minimally escaped (`"`, `\`, `\b`, `\f`, `\n`, `\r`, `\t`, and `\u00xx` for other control characters below `0x20`; other UTF-8 preserved)
- number and literal tokens preserved verbatim; numeric lexemes are **not** normalized (`1e2` and `100` hash differently)
- insignificant whitespace removed
- nesting depth limited to 10000 (matching Go `encoding/json`)
- structural node count limited by `--max-json-nodes`

```
id_0 = hex(SHA-256("delta-proxy/prefix/v2" || 0x00 || canonical(message_0)))
id_i = hex(SHA-256(id_{i-1} || 0x00 || canonical(message_i)))

tools_id = hex(SHA-256("delta-proxy/tools/v2" || 0x00 || canonical(tools)))
```

Identifiers are 64 lowercase hexadecimal characters; `id_{i-1}` is the previous identifier string encoded as ASCII bytes. Protocol version `2` marks the canonicalization/number-preservation definition; v1 data is not hash-compatible.

### Preservation semantics

`delta-server` parses only the top-level object structure and keeps each member's raw JSON value bytes. Untouched members keep their original values (including number formatting, string escapes, and nested whitespace); original member order is preserved. Replaced `messages` and tools arrays reuse raw element bytes. Top-level duplicate keys are resolved last-value-wins at the first key position, top-level keys are re-encoded with minimal escaping, and separators are compacted, so the forwarded document is semantically and value-preserving rather than guaranteed byte-for-byte identical to an arbitrary whitespace-formatted input.

### Identification and auth to upstream

- The configured upstream URL is parsed with no query or fragment allowed.
- Userinfo in `--upstream` (`http://user:pass@host`) is applied as HTTP Basic authorization when the caller did not supply an `Authorization` header; stats and logs omit userinfo.
- Standard `X-Forwarded-For`, `X-Forwarded-Host`, and `X-Forwarded-Proto` are set from the direct peer by default; incoming `X-Forwarded-*` values from callers are discarded so clients cannot spoof them. Set `--trust-forwarded-headers` only when running directly behind a trusted proxy that manages that chain.

### HTTP status codes

Proxy-generated errors use RFC 9457 Problem Details:

```json
{"title":"Bad Request","status":400,"detail":"messages must be a JSON array"}
```

| Status | Condition |
| --- | --- |
| `400` | Invalid UTF-8/JSON/object, `messages` not an array, invalid compressed data, invalid identifier, unsupported protocol version, or invalid request path |
| `405` | Wrong method on a reserved path |
| `409` | Delta cache miss; retry with full payload |
| `413` | Delta request body, decompressed payload, reconstructed payload, message count, or JSON structure exceeds its limit |
| `415` | Unsupported `Content-Encoding` on the delta endpoint |
| `502` | Upstream request failed, including TLS handshake or certificate verification failure to `delta-server`/upstream |

## Control endpoints

Both proxies:

- `GET`/`HEAD /healthz` — `{"status":"ok"}`
- `GET`/`HEAD /delta/stats` — metrics and cache snapshot
- `POST /delta/flush` — `delta-server` clears its message/tools caches; `delta-client` clears its local known-identifier caches. Counters are preserved. Control paths are not proxied upstream; `/delta` and unknown `/delta/*` paths return `404`.

Server stats:

```json
{
  "upstream": "http://127.0.0.1:9000",
  "metrics": {
    "requests": 0,
    "delta_hits": 0,
    "delta_misses": 0,
    "tools_hits": 0,
    "wire_in_bytes": 0,
    "expanded_bytes": 0,
    "wire_saved_pct": 0
  },
  "message_cache": {
    "entries": 0, "bytes": 0, "max_bytes": 0,
    "hits": 0, "misses": 0, "evictions": 0
  },
  "tools_cache": {
    "entries": 0, "bytes": 0, "max_bytes": 0,
    "hits": 0, "misses": 0, "evictions": 0
  }
}
```

Client stats:

```json
{
  "upstream": "https://127.0.0.1:8443",
  "metrics": {
    "requests": 0,
    "delta_requests": 0,
    "tools_elided": 0,
    "delta_misses": 0,
    "raw_bytes": 0,
    "wire_bytes": 0,
    "saved_pct": 0
  },
  "prefix_cache": {
    "entries": 0, "bytes": 0, "max_bytes": 0,
    "hits": 0, "misses": 0, "evictions": 0
  },
  "tools_cache": {
    "entries": 0, "bytes": 0, "max_bytes": 0,
    "hits": 0, "misses": 0, "evictions": 0
  }
}
```

Metric definitions:

- Server `requests` counts delta-endpoint calls handled (including failed reads/validation); `delta_hits` counts requests that reconstructed a prefix; `delta_misses` counts `409` responses; `tools_hits` counts tools restorations; `wire_in_bytes` counts received chat request body bytes (still compressed); `expanded_bytes` counts serialized payloads accepted for forwarding.
- Client `requests` counts delta-endpoint calls; `delta_requests` and `tools_elided` count **initial** attempts that used a prefix/tools identifier; `delta_misses` counts `409` responses bearing `X-Delta-Miss` (even if the retry later fails); `raw_bytes` counts decoded incoming body bytes once per request; `wire_bytes` counts compressed bodies prepared for sending, including retry attempts.
- Cache `bytes` is an accounting estimate: raw cached bytes plus 128 bytes per entry for keys and container overhead (message entries also include their parent identifier). Actual Go heap usage is higher than this estimate, especially for many small entries. Client `prefix_cache.misses` counts every lookup probe, including suffix scans.
- Passthrough traffic is not included in metrics. `upstream` is shown without userinfo, query, or fragment.

## Configuration

### Server flags

| Flag | Default | Description |
| --- | --- | --- |
| `--listen` | `127.0.0.1:8443` | HTTPS listen address |
| `--upstream` | required | Upstream base URL (`http`/`https`), optional path prefix; query/fragment rejected |
| `--endpoint` | `/v1/chat/completions` | Delta endpoint path (absolute, non-root, not under `/delta/`) |
| `--max-request-bytes` | `67108864` (64 MiB) | Maximum delta-endpoint request, decompressed, and reconstructed payload size |
| `--max-messages` | `10000` | Maximum `messages` array length and prefix reconstruction depth |
| `--max-json-nodes` | `200000` | Maximum JSON structural nodes per parsed value |
| `--message-cache-bytes` | `0` (4× `--max-request-bytes`) | Message cache byte budget |
| `--tools-cache-bytes` | `0` (2× `--max-request-bytes`) | Tools cache byte budget |
| `--cache-ttl` | `0` | Sliding cache TTL; `0` disables expiry |
| `--upstream-response-header-timeout` | `0` | Timeout waiting for upstream response headers; `0` = no timeout |
| `--read-header-timeout` | `10s` | Maximum duration for reading request headers (positive) |
| `--read-timeout` | `0` | Maximum duration for reading an entire request (`0` = no timeout) |
| `--write-timeout` | `0` | Maximum duration for writing a response (`0` = no timeout; required for long streams) |
| `--idle-timeout` | `120s` | Maximum idle keep-alive duration (positive) |
| `--shutdown-timeout` | `15s` | Graceful shutdown timeout (positive) |
| `--trust-forwarded-headers` | `false` | Preserve incoming `X-Forwarded-For/Host/Proto` (only behind a trusted proxy) |
| `--tls-cert` / `--tls-key` | empty | Formal PEM certificate/key; when omitted, an in-memory self-signed `delta-server` certificate is generated |
| `--tls-client-ca` | empty | PEM CA bundle requiring and verifying client certificates (mutual TLS) |

### Client flags

| Flag | Default | Description |
| --- | --- | --- |
| `--listen` | `127.0.0.1:8081` | Local HTTP listen address for callers |
| `--upstream` | required | Delta server `host:port` or `https://host:port`; plain `http://` rejected |
| `--endpoint` | `/v1/chat/completions` | Delta endpoint path (absolute, non-root, not under `/delta/`) |
| `--max-request-bytes` | `67108864` (64 MiB) | Maximum delta-endpoint request and decompressed payload size |
| `--max-messages` | `10000` | Maximum `messages` array length |
| `--max-json-nodes` | `200000` | Maximum JSON structural nodes per parsed value |
| `--compression-level` | `3` | zstd level 1–22 (mapped to library speed tiers; ≥18 uses significantly more memory) |
| `--prefix-cache-bytes` | `16777216` (16 MiB) | Known prefix identifier budget |
| `--tools-cache-bytes` | `2097152` (2 MiB) | Known tools identifier budget |
| `--cache-ttl` | `0` | Known identifier sliding TTL; `0` disables expiry |
| `--upstream-response-header-timeout` | `0` | Timeout waiting for response headers; `0` = no timeout |
| `--read-header-timeout` | `10s` | Maximum duration for reading request headers (positive) |
| `--read-timeout` | `0` | Maximum duration for reading an entire request (`0` = no timeout) |
| `--write-timeout` | `0` | Maximum duration for writing a response (`0` = no timeout; required for long streams) |
| `--idle-timeout` | `120s` | Maximum idle keep-alive duration (positive) |
| `--shutdown-timeout` | `15s` | Graceful shutdown timeout (positive) |
| `--trust-forwarded-headers` | `false` | Preserve incoming `X-Forwarded-For/Host/Proto` (only behind a trusted proxy) |
| `--client-cert` / `--client-key` | empty | PEM client certificate/key for TLS or mutual TLS to the delta server |
| `--server-ca` | empty | PEM CA bundle for strict server verification (disables the `delta-server` self-signed fallback) |
| `--server-name` | empty | Verification/SNI name override (default: upstream host) |
| `--tls-insecure-skip-verify` | `false` | Accept any HTTPS server certificate (encryption without server authentication) |

Numeric configuration rejects negative values. Zero values: cache TTL and upstream response-header timeout mean disabled/unbounded; budgets/limits with derived defaults are documented above; `--compression-level 0` selects the default level 3. `--read-header-timeout`, `--idle-timeout`, and `--shutdown-timeout` must be positive; `--read-timeout` and `--write-timeout` are non-negative (`0` = no timeout). When a custom `Config.Transport` is supplied, `UpstreamResponseHeaderTimeout` is not applied (configure your transport directly).

### Default rationale

- **`--max-request-bytes` = 64 MiB**: a 1M-token text history is roughly 4 MiB of JSON; multimodal OpenAI-style requests commonly contain a few inline images of a few MB each (base64 expands by 4/3, so ~20 MB inline data becomes ~27 MB) plus tool schemas and history. 64 MiB covers that with headroom while staying bounded.
- **Message cache = 4× max request (256 MiB at default)**: holds about four maximum-size multimodal histories or ~64 text-only 1M-token histories.
- **Tools cache = 2× max request**: guarantees any single valid tools payload fits with margin, so uncacheable tools are never acknowledged.
- **`--max-messages` = 10000**: even at ~100 tokens per message, a 1M-token conversation has about 10k messages; bounds per-request metadata and prefix reconstruction work.
- **`--max-json-nodes` = 200000**: typical long histories contain tens of thousands of JSON values; dozens of image parts add a few hundred nodes. The limit leaves headroom while bounding worst-case structural memory use.
- **Cache TTL = 0**: eviction is driven by byte budgets; optional sliding TTL can be configured.
- **Upstream response-header timeout = 0**: inherits `net/http.Transport` default (no timeout) for long prefill/generation latency; set a bound explicitly if needed.
- **Compression level = 3**: zstd's documented default (`ZSTD_CLEVEL_DEFAULT`). Numeric levels map to the compressor's speed tiers; high tiers can use substantial memory.
- **Client prefix cache = 16 MiB / tools cache = 2 MiB**: at 128 accounted bytes per identifier this holds ~131k prefixes and ~16k tool identifiers.
- **Loopback listen defaults (`delta-client` 8081, `delta-server` 8443)**: safe by default; set `--listen 0.0.0.0:8443` explicitly in containers or service meshes.
- **Read-header 10s / idle 120s**: slowloris and keep-alive hardening; total read/write timeouts are not set because delta bodies can be large and responses can be long-lived streams.
- **Upstream pool 64 idle connections per host**: sized for a single-upstream reverse proxy under concurrent delta traffic so connections and TLS sessions are reused instead of re-handshaking.
- **Shutdown 15s**: half of Kubernetes' default 30s termination grace period.

## Using as a Go library

Importable packages:

- `delta` — `Canonicalize`/`CanonicalizeWithLimit`, raw-preserving `Document`/`SplitArray`/`JoinArray` (with node-limit variants), Merkle identifiers, byte-bounded `Cache`, compression codecs
- `server` — `server.New(server.Config)` returns an `http.Handler`; `Config.Transport` accepts a custom `http.RoundTripper`
- `client` — `client.New(client.Config)` returns an `http.Handler`; `Config.Transport` accepts a custom `http.RoundTripper`

Both handlers expose `Stats()` snapshots and `CloseIdleConnections()`. The default transport inherits Go's `DefaultTransport` settings with the proxy pool/session-cache tuning described above; pass `Config.Transport` to tune pooling, timeouts, or TLS, in which case `UpstreamResponseHeaderTimeout` is not applied automatically.

The CLI enforces HTTPS for the `delta-client` → `delta-server` link and the `delta-server` self-signed fallback described above. When embedding the handlers directly, `server.New` returns an `http.Handler` (run it in an HTTP or HTTPS `http.Server` yourself), and `client.New` uses whatever `Config.Upstream` and `Config.Transport` you provide (including custom TLS configurations).

## Connection reuse and overhead

Connection reuse is enabled on every hop:

- **Caller → `delta-client`**: local HTTP/1.1 keep-alive; **`delta-client` → `delta-server`** and **`delta-server` → upstream**: Go `net/http` HTTP/1.1 keep-alive and HTTP/2 over TLS (when negotiated via ALPN) reuse sockets for sequential and concurrent requests.
- **`delta-client` → `delta-server` and `delta-server` → upstream**: both use one pooled `http.Transport` per process. The built-in transport keeps up to 100 idle connections total and **64 idle connections per upstream host** (Go's default of two per host is sized for many-host clients; a proxy talks to a single upstream and would otherwise handshake repeatedly under bursts). Idle connections live for 90 seconds and close when the process shuts down.
- **TLS session reuse**: client TLS configs keep a 64-entry session cache so reconnect handshakes can resume sessions instead of doing full certificate exchanges.
- **409 cache-miss retry**: the failed `409` response body (a small problem document) is drained before closing, so the immediate retry normally reuses the same pooled connection. The retry does recompute the delta payload and zstd frame, which is the expected cost of a rare miss.
- **HTTP/2 multiplexing**: the `delta-client` → `delta-server` hop and HTTPS upstreams negotiate HTTP/2 via standard ALPN and reuse one connection for concurrent streams. The local caller → `delta-client` listener is HTTP/1.1 keep-alive (HTTP/2 prior-knowledge is not enabled there).

Tunables: pass `Config.Transport` in library usage (or put the process behind a service mesh/load balancer with its own connection pooling) to customize pool sizes, idle timeouts, or HTTP/2 behavior. `CloseIdleConnections()` is called during graceful shutdown.

## Testing

```sh
make test        # go test -race ./...
make vet
make fmt-check
make fuzz        # canonicalization, document, array fuzz smoke tests
```

Tests cover canonicalization/hash vectors, UTF-8 rejection, node and message limits, raw-value preservation, multimodal image payloads and elision, cache eviction/oversized rejection/TTL/concurrency, zstd/gzip round trips/window limits, delta reconstruction, cache-miss recovery, ack-gated caching, header filtering, forward/auth behavior, ReverseProxy passthrough semantics, streaming flush, size limits, and end-to-end client/server/upstream flows.

## Design notes and limitations

- Caches are process-local and shared across callers. With multiple server replicas, use session affinity or rely on `409` recovery. There is no per-tenant cache isolation; use separate deployments or trusted client prefixes when strong isolation is required.
- Generated JSON requires the `messages`/`tools` shape above; unsupported shapes receive `400`. Other endpoints are proxied transparently.
- Canonicalization is defined by this protocol and intentionally simple to implement across languages; it is not RFC 8785. Numeric lexemes are not normalized, so equal numbers written differently produce different hashes.
- The middle link is always HTTPS, but the default `delta-server` self-signed trust is not server authentication. Control endpoints are unauthenticated unless `--tls-client-ca` mTLS or an external gateway enforces authentication. Bind listeners to loopback or trusted networks accordingly.
- Delta-endpoint request bodies are buffered up to `--max-request-bytes`; passthrough paths stream without this limit. Cache budgets are accounting estimates, not hard Go heap limits; total concurrent request memory depends on deployment concurrency limits.
- Response bodies are streamed via `httputil.ReverseProxy` using standard flush behavior (immediate for SSE/chunked responses); response `Content-Encoding` and `Content-Length` are preserved.
- Non-delta paths are proxied without buffering or modification apart from standard `X-Forwarded-*` headers, upstream basic auth, and removal of reserved `X-Delta-*` headers.
- TTL expiry is lazy (checked on access); expired entries may remain counted until accessed or evicted.
- Redirect responses from upstream are returned to the caller, not followed.
- No upstream response-body timeout or global concurrency/memory semaphore is enforced; rely on request cancellation, transport configuration, and deployment limits. `--read-timeout`/`--write-timeout` default to no timeout to support large uploads and long-lived streams.
- Ack headers are verified against the cache at commit time; a later concurrent eviction can still invalidate a prefix, in which case the next request self-heals through `409`.

## License

MIT — see [LICENSE](LICENSE).

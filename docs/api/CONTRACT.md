# API Contract and Compatibility

DSTerm is a standalone runtime service. Its HTTP and WebSocket interfaces are
public contracts for any client; no client-specific behaviour is part of the
server contract.

## Discovery: `GET /status`

The endpoint returns the daemon version, protocol compatibility range, and
coarse capability list. It remains a liveness endpoint: a client must be able
to read the response even when it discovers a protocol mismatch.

Example:

```json
{
  "status": "OK",
  "version": "1.13.6",
  "protocol_version": "1",
  "min_client_protocol": "1",
  "capabilities": [
    "terminal",
    "silent-exec",
    "execute-command",
    "lsp",
    "dap",
    "mcp",
    "extension-host",
    "agents",
    "ai",
    "assets",
    "fs",
    "sysmon",
    "ports",
    "proxy",
    "web"
  ]
}
```

`protocol_version` and `min_client_protocol` are strings on the wire. Do not
change their JSON types without a breaking protocol-version bump.

### Capability semantics

The `capabilities` array is a coarse inventory of API subsystems compiled into
the running binary. It answers **“does this binary expose this subsystem?”**,
not **“is this subsystem enabled, configured, authenticated, or currently
healthy?”**

For example, `fs` means the filesystem routes are present. It does not mean
the filesystem is enabled by configuration. Clients must still handle normal
authorization, configuration, and runtime errors from individual endpoints.

The canonical capability vocabulary is maintained in
`contracts/status_contract.json`:

- `capability_catalog.always`: always advertised by this build.
- `capability_catalog.feature_gated`: advertised only when the corresponding
  Cargo feature is enabled.

Subsystems may expose a more detailed discovery endpoint. Such endpoint-specific
discovery is authoritative for fine-grained options; the `/status` list should
not grow into a dump of every setting.

### Protocol compatibility

The server reports:

- `protocol_version`: the protocol level implemented by this daemon.
- `min_client_protocol`: the oldest client protocol level the daemon supports.

Clients should compare their protocol level with this range before using
protocol-dependent features. A version mismatch must not make the liveness
probe fail. A client must not assume that a feature exists merely because the
daemon is reachable.

Additive response fields and new optional capabilities do not require a
protocol bump. Removing or changing a field's type or meaning, changing status
semantics, or changing WebSocket framing requires a breaking protocol bump.
See `contracts/CONTRACT.md` for the versioning policy.

## Error handling

HTTP status codes are the primary machine-readable indication of request
success or failure. Existing endpoints predate a shared error envelope and
currently return a mixture of `{"error":"..."}`, endpoint-specific result
objects, and plain-text WebSocket-upgrade failures.

Until the error migration is complete:

- Clients must branch on the HTTP status code, not on human-readable error
  text.
- The `error` string, when present, is diagnostic text and is not a stable
  identifier.
- Clients must tolerate additional JSON fields.
- Clients must not assume every failure body is JSON.
- WebSocket clients must handle an HTTP error response before the upgrade.

The compatibility-preserving migration target is to retain existing response
fields and add a stable top-level `code` string to JSON error bodies. Existing
`error` text will remain available for display and diagnostics. New error
codes must be documented, stable across releases, and independent of
implementation-specific operating-system messages. Do not replace an existing
error body with a new envelope in a minor protocol revision.

## Client independence

DSTerm does not identify or depend on a particular IDE. Clients discover
capabilities and use documented HTTP/WebSocket contracts. Client-specific UI,
editor lifecycle, project discovery, and local document access remain outside
DSTerm.

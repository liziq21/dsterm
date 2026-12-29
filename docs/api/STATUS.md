# Status and Capability Discovery API

## GET /status

Returns the daemon liveness state, software version, wire-protocol compatibility
range, and coarse capability inventory.

```http
GET /status
```

### Response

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
  ],
  "home": "/home/user"
}
```

The `home` field is conditional: it is returned to loopback callers and
authenticated callers, and withheld from unauthenticated remote callers.

| Field | Type | Meaning |
| --- | --- | --- |
| `status` | string | Liveness marker. Currently `OK`. |
| `version` | string | DSTerm package version. |
| `protocol_version` | string | Wire-protocol level spoken by this daemon. |
| `min_client_protocol` | string | Oldest client protocol level this daemon supports. |
| `capabilities` | string[] | Coarse capabilities implemented by this binary. |
| `home` | string, optional | Host home directory; access-controlled. |

Protocol version fields intentionally remain JSON strings for compatibility.
Do not change them to numbers without a breaking protocol-version change.

## Capability semantics

The `capabilities` list describes what the binary implements, not whether a
feature is currently enabled, authorized, configured, or healthy. For example,
the presence of `fs` does not bypass the filesystem configuration gate, and
the presence of `ports` does not mean port termination is enabled.

Clients must treat the response as a coarse discovery mechanism. They must
still handle per-operation errors and use subsystem-specific discovery
endpoints where available (for example, AI capability discovery).

A capability string is additive. Adding one does not require a protocol bump.
Removing or redefining a capability in a way that changes existing client
behaviour requires compatibility review and may require a protocol bump.

## Client protocol announcement

Clients may send:

- `X-DS-Version`: client software version (informational).
- `X-DS-Protocol`: client wire-protocol level (informational).

DSTerm currently logs these values for diagnostics. The protocol announcement
does not authenticate a request and does not cause `/status` to reject a
client. Clients remain responsible for comparing their protocol level with
the daemon's advertised range before relying on optional API surfaces.

## Related contract

The machine-readable response contract is
[`contracts/status_contract.json`](../../contracts/status_contract.json).
The protocol bump policy is documented in
[`contracts/CONTRACT.md`](../../contracts/CONTRACT.md).

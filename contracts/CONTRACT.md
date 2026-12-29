# DSTerm client API contracts

DSTerm is an independently versioned runtime service. Clients (IDEs, editor
plugins, command-line tools, and other integrations) update and ship separately
from the daemon. Nothing guarantees that a client and DSTerm are updated
together, so every wire surface a client consumes is a **public contract**, not
an implementation detail.

This directory contains machine-readable contract files. The Rust test suite
pins the server implementation to these files. Individual clients may also
validate the same contract in their own independent test suites, but DSTerm
does not depend on any particular client repository or release process.

| Contract | Surface | Server-side validation |
| --- | --- | --- |
| `status_contract.json` | `GET /status` handshake | `status_body_matches_the_shared_contract` |
| `ai_contract.json` | 16 `/ai/*` HTTP routes + `generate` WS stream | `contract_parity` |

## Protocol version

`GET /status` carries two strings:

- `protocol_version` — the level the daemon speaks.
- `min_client_protocol` — the oldest client level it will serve.

A client may advertise its protocol level in the `X-DS-Protocol` request
header. DSTerm currently logs a warning when the advertised level is newer
than the daemon or older than `min_client_protocol`; this header is
observational and is not an authentication mechanism.

Compatibility is deliberately **fail-open for liveness**: a version mismatch
does not make the health probe unavailable. Clients must independently decide
whether the protocol level is sufficient for the features they intend to use.
A successful `/status` response alone does not guarantee that every optional
feature is configured or available.

## Bump rules

1. **Additive changes do not bump the protocol.** A new optional response
   field, a new route, or a new capability string may be added without a
   protocol bump. Old clients should ignore unknown keys; new clients should
   treat missing optional keys as the older behaviour.
2. **Changes a shipped client would misread bump `protocol_version`.**
   Examples include removing or renaming a field, changing a field type,
   changing the meaning of a status code, or changing message framing.
3. **`min_client_protocol` follows a breaking bump** once the oldest
   supported client is known to speak the new level. It may never exceed
   `protocol_version`.
4. **Update the contract with the implementation.** Do not change a wire shape
   in a handler or test without updating its contract file.

## Capability semantics

The `capabilities` array in `GET /status` is a coarse list of capabilities
implemented by the running binary. It is not a promise that every capability
is enabled by configuration, authorized for the caller, or currently healthy.
Subsystem-specific discovery endpoints and operation responses remain
authoritative for fine-grained availability.

## Error compatibility

Error response bodies are not yet fully uniform across all existing routes.
Until a route adopts a documented common error envelope, clients must handle
its documented HTTP status and response body rather than assume one global
shape. New common error fields must be additive and must not change the
existing type or meaning of an `error` field without a protocol-version bump.

## Not covered yet

The contract files pin selected wire shapes, not generated shared code. Rust
types and client types are still maintained independently and should be
validated through contract-parity tests where a client chooses to consume
these files. DSTerm itself must remain independent of all client
implementations.

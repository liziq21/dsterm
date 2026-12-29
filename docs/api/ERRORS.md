# HTTP API Error Contract

## Current compatibility rule

DSTerm currently has legacy routes that return different error body shapes.
Some return `{"error":"..."}`, some include additional fields such as an
operation or session ID, and some use subsystem-specific response types.

Until a route documents and adopts the common envelope below, clients must
handle the route's documented status codes and response shape. Clients must
not assume every error response has the same JSON structure.

## Common envelope for new and migrated routes

New or migrated HTTP routes should return:

```json
{
  "error": "Human-readable explanation",
  "code": "stable_machine_readable_code"
}
```

Rules:

- `error` remains a string for compatibility with existing clients that
  already display or parse it.
- `code` is a stable, lowercase `snake_case` identifier intended for
  programmatic handling.
- Additional context may be included in a documented `details` object, but
  must not contain credentials, authentication tokens, or other secrets.
- The HTTP status code remains authoritative for broad error classification.
- Error messages are for diagnostics and may change; clients should branch on
  `code`, not on message text.
- A route must not change an existing `error` field from a string to an object.
- New fields are additive. Removing or changing the type/meaning of an
  existing field requires a protocol compatibility review.

## Recommended code categories

| HTTP status | Example code | Meaning |
| --- | --- | --- |
| 400 | `invalid_request` | Invalid request shape or parameter. |
| 401 | `unauthorized` | Missing or invalid authentication. |
| 403 | `forbidden` | Caller is not permitted to perform the operation. |
| 404 | `not_found` | Requested resource does not exist. |
| 409 | `conflict` | Resource state conflicts with the requested operation. |
| 413 | `payload_too_large` | Request or resource exceeds a documented limit. |
| 422 | `unsupported_operation` | Request is valid but the operation is unavailable. |
| 429 | `rate_limited` | Caller exceeded a documented rate limit. |
| 500 | `internal_error` | Unexpected server-side failure. |
| 503 | `service_unavailable` | Required subsystem is temporarily unavailable. |

A subsystem may define more specific codes, but a code's meaning must remain
stable once published.

## WebSocket errors

WebSocket endpoints must document their handshake HTTP errors separately from
post-upgrade protocol messages. A route must not silently assume that an HTTP
error envelope is valid as a WebSocket text frame.

Each WebSocket protocol must define:

- Which failures occur before upgrade and their HTTP status/body.
- Which failures occur after upgrade and the message type/schema.
- Whether the connection is closed after an error and the close-code policy.
- Whether a client may retry, reconnect, or must create a new session.

## Currently migrated routes

- `POST /lsp/start`, `POST /lsp/reconnect`, and `POST /lsp/kill` return
  stable route-specific `code` values while preserving the string-valued
  `error` field.
- DAP, MCP, Extension Host, and Agent process-start routes return
  `session_conflict` or `process_spawn_failed` while preserving the legacy
  `id` and string-valued `error` fields.
- `/fs/*` routes use the generic stable code derived from their HTTP status
  while preserving the string-valued `error` field.
- Interactive terminal JSON error responses include stable codes such as
  `invalid_request`, `pty_open_failed`, `resize_failed`, and `not_found`.
  Existing HTTP 200 error-body behaviour is intentionally preserved.

Other routes retain their existing response shapes until migrated and tested.

## Migration strategy

Error normalization is incremental and route-local:

1. Document the current response before changing it.
2. Add stable `code` values while preserving existing fields and their types.
3. Add tests for HTTP status, legacy fields, and the new code.
4. Update the route's API documentation.
5. Only remove or reshape legacy fields during an explicitly versioned breaking
   protocol change.

Do not perform a blanket conversion of all handlers in one change. That would
create unnecessary compatibility risk for independently released clients.

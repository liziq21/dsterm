# API Contract Index

DSTerm is an independently versioned runtime service. Its HTTP and WebSocket
interfaces are public contracts for any client; DSTerm does not depend on a
specific IDE, editor plugin, or client release process.

- [Status and capability discovery](./STATUS.md) — protocol compatibility and
  coarse runtime capabilities.
- [HTTP error contract](./ERRORS.md) — stable machine-readable errors and
  backwards-compatible migration rules.
- [Subsystem API documentation](./) — endpoint-specific request, response,
  authentication, and lifecycle contracts.

The machine-readable handshake schema is
[`contracts/status_contract.json`](../../contracts/status_contract.json).
The protocol bump policy is documented in
[`contracts/CONTRACT.md`](../../contracts/CONTRACT.md).

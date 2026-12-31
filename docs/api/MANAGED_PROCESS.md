# Managed Process API

The managed process API is for IDE-owned long-running tools (for example, Dart Tooling Daemon and Flutter Widget Preview). It is distinct from interactive PTY sessions, one-shot shell execution, and protocol-specific LSP/DAP bridges.

All routes are protected by the daemon's normal `X-Dsterm-Loopback` authentication middleware when `--token` is configured.

## Start

```http
POST /process/start
Content-Type: application/json
```

```json
{
  "id": "widget-preview-1",
  "command": "/data/data/com.termux/files/usr/bin/flutter",
  "args": ["widget-preview", "start", "--machine", "--web-server"],
  "cwd": "/data/data/com.termux/files/home/project",
  "env": {"TERM": "dumb"}
}
```

The server calls the executable directly; it does not invoke a shell or parse a command string. `args` is passed as argv without shell interpolation. `cwd` and `env` are optional.

Successful response:

```json
{"id":"widget-preview-1","pid":12345,"state":"running"}
```

IDs must contain 1-128 printable characters and be unique among retained sessions. Exited sessions remain queryable for ten minutes, then their status and output history are reclaimed.

## Status

```http
GET /process/{id}
```

Running:

```json
{"id":"widget-preview-1","pid":12345,"state":"running","exit":null}
```

Exited:

```json
{
  "id":"widget-preview-1",
  "pid":12345,
  "state":"exited",
  "exit":{"exit_code":0,"signal":null,"finished_at_ms":1798700000000}
}
```

## Output stream

Mint a short-lived, single-use WebSocket credential through the authenticated HTTP API:

```http
POST /process/{id}/ticket
```

```json
{"id":"widget-preview-1","ticket":"<32 hex characters>","expires_in":30}
```

Then connect the browser WebSocket with the ticket (never put the long-lived loopback token in a URL):

```http
GET /process/{id}/stream?ticket=<ticket>&after=0
Upgrade: websocket
```

Each WebSocket text message is a JSON event. stdout and stderr are independent:

```json
{"type":"output","id":"widget-preview-1","seq":1,"stream":"stdout","data":"Preview server ready\n"}
{"type":"output","id":"widget-preview-1","seq":2,"stream":"stderr","data":"warning: ...\n"}
```

The exit event carries the final status:

```json
{"type":"exit","id":"widget-preview-1","seq":3,"exit":{"exit_code":0,"signal":null,"finished_at_ms":1798700000000}}
```

The daemon retains up to 1 MiB of recent output per process. Reconnect with `?after=<last-seen-seq>` to replay retained events and continue receiving live output. If the client disconnects, the process continues running. Output chunks are UTF-8-lossy decoded; this API is intended for text-oriented tool output.

## Terminate

```http
POST /process/{id}/kill
```

On Unix the daemon sends SIGTERM to the process group, waits up to two seconds, then sends SIGKILL to the group if it is still alive. The response acknowledges the termination request; query status or consume the exit event for the final exit code. The daemon also terminates all managed process groups during graceful shutdown.

## Errors

Errors are JSON objects with stable `code` values:

- `invalid_process_id`, `invalid_command`: HTTP 400
- `process_conflict`: HTTP 409
- `process_not_found`: HTTP 404
- `process_spawn_failed`, `process_pid_unavailable`: HTTP 500

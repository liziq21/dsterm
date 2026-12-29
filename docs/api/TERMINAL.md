# Interactive Terminal API

Create, connect to, resize, and terminate PTY-based interactive terminal sessions.

Terminal JSON error bodies preserve the string-valued `error` field and
include a stable machine-readable `code` field. Some legacy terminal
operations still return an error body with HTTP 200; this status behaviour is
preserved for compatibility. Clients should inspect the response body as
documented rather than assuming every failure uses a non-2xx status.

## Create Terminal

```text
POST /terminals
```

Spawns a shell (`login` by default, or a custom program set via `-c` flag) inside a new pseudo-terminal (PTY) and returns its PID.

### Request Body

```json
{
  "cols": 80,
  "rows": 24
}
```

| Field | Type | Required | Description |
| ------- | ------ | ---------- | ------------- |
| `cols` | number or string | Yes | Terminal width in columns |
| `rows` | number or string | Yes | Terminal height in rows |

### Response

```text
200 OK
12345
```

The response body is a plain text string containing the PID of the spawned child process.

### Errors

```json
{
  "error": "Failed to open PTY: ...",
  "code": "pty_open_failed"
}
```

| Status | Condition |
| -------- | ----------- |
| 404 | PID not found (no active session) |
| 500 | PTY open failed (both `portable-pty` and TIOCGPTPEER fallback exhausted) |
| 500 | Command spawn failed (e.g. program not found) |
| 500 | PTY reader/writer cloning failed |

---

## Terminal WebSocket Ticket (authenticated clients)

```text
POST /terminals/{pid}/ticket
```

Create a short-lived credential for a browser WebSocket client that cannot set
custom request headers. This endpoint requires the normal
`X-Dsterm-Loopback` authentication header when DSTerm is configured with
`--token`. The terminal PID must identify an active PTY session.

### Response

```json
{ "ticket": "<32 lowercase hexadecimal characters>", "expires_in": 30 }
```

The ticket expires after 30 seconds, is bound to the requested PID, and can
be consumed only once. Connect using
`GET /terminals/{pid}?ticket=<ticket>`. Never put the long-lived DSTerm
Token in a WebSocket URL. A ticket for another PID, an expired ticket, or a
reused ticket is rejected. Tickets are omitted from request trace logs.

## Terminal WebSocket

```text
GET /terminals/{pid}
```

Upgrades to a WebSocket connection for an interactive terminal session. The PID must match a value returned from `POST /terminals`.

### Protocol

Once upgraded, the connection uses **binary frames** for terminal I/O and **text frames** for control messages.

#### Client → Server (Binary)

Any binary data sent by the client is written directly to the PTY master. This is typically user keystrokes.

#### Server → Client (Binary)

The server streams PTY output as raw binary data. Output is **coalesced** to reduce frame overhead:

- A flush is triggered every **8 milliseconds** if data is buffered.
- A flush is also triggered immediately if the coalesce buffer reaches **8 KB**.

#### Reconnect / Scrollback Replay

When a new WebSocket connects to an existing terminal session, the server reads
the configured scrollback tail and, when it is non-empty, sends it as one
binary message before entering the live-output loop. The client should clear
its display before connecting.

There is **no replay-complete control message or delimiter** in the current
protocol. In particular, the server does not send a `replay_complete` text
frame. Clients must not wait for such a frame. Because the replay data and
live PTY output both use binary frames, clients cannot reliably identify the
exact replay/live boundary from the WebSocket protocol alone.

After the initial replay send attempt, live PTY output streaming begins.

#### Command Exit (Shell Integration)

For sessions started with default settings, dsterm injects a shell‑integration
script (bash/zsh/fish) that emits `OSC 633 ; D ; <exit_code> ST` at every
prompt. dsterm strips these escapes from the binary stream and emits one
text frame per command:

```json
{"type":"command_exit","exit_code":0}
```

The IDE pairs this with whatever command it most recently sent. Integration
is disabled when dsterm is started with `-c <custom-command>`.

#### Process Exit

When the spawned process exits, the server sends:

```json
{
  "type": "exit",
  "data": {
    "exit_code": 0,
    "signal": null,
    "message": "Process exited successfully"
  }
}
```

| Field | Type | Description |
| ------- | ------ | ------------- |
| `exit_code` | number or null | Process exit code |
| `signal` | string or null | Signal that terminated the process (if any) |
| `message` | string | Human-readable exit description |

After sending the exit message, the session is removed and the WebSocket is closed.

---

## List Active Terminals

```text
GET /terminals
```

Returns the active terminal sessions:

```json
{
  "terminals": [
    { "pid": 12345, "terminalId": "session-identifier" }
  ]
}
```

An empty `terminals` array means no active PTY sessions are registered.

## Resize Terminal

```text
POST /terminals/{pid}/resize
```

Resizes the PTY dimensions for an active terminal session.

### Request Body

```json
{
  "cols": 132,
  "rows": 43
}
```

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `cols` | number or string | Yes | New width in columns |
| `rows` | number or string | Yes | New height in rows |

### Response

```json
{
  "success": true
}
```

### Errors

```json
{
  "error": "Session not found",
  "code": "not_found"
}
```

```json
{
  "error": "Failed to resize: ...",
  "code": "resize_failed"
}
```

| Status | Condition |
|--------|-----------|
| 200 (with error body) | Session not found or resize ioctl failed |
| 500 | Internal error |

---

## Terminate Terminal

```text
POST /terminals/{pid}/terminate
```

Kills the child process of an active terminal session and cleans up the scrollback file.

### Response

```json
{
  "success": true
}
```

### Errors

```json
{
  "error": "Session not found"
}
```

```json
{
  "error": "Failed to terminate terminal {pid}: ...",
  "code": "termination_failed"
}
```

| Status | Condition |
| -------- | ----------- |
| 200 (with error body) | Session not found or kill failed |

---

## Examples

### Create + Connect (JavaScript)

```javascript
// 1. Create terminal
const res = await fetch('http://localhost:8767/terminals', {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ cols: 80, rows: 24 })
});
const pid = (await res.text()).trim();

// If DSTerm was started with --token, include the X-Dsterm-Loopback
// header in both HTTP requests below. Never put that long-lived token
// in the WebSocket URL.
const ticketRes = await fetch(`http://localhost:8767/terminals/${pid}/ticket`, {
  method: 'POST'
});
const { ticket } = await ticketRes.json();

// 2. Connect WebSocket using the short-lived, PID-bound ticket
const ws = new WebSocket(`ws://localhost:8767/terminals/${pid}?ticket=${encodeURIComponent(ticket)}`);
ws.binaryType = 'arraybuffer';

ws.onmessage = (event) => {
  if (event.data instanceof ArrayBuffer) {
    // PTY output — render to terminal
  } else {
    // JSON control message
    const msg = JSON.parse(event.data);
    if (msg.type === 'exit') {
      console.log('Process exited:', msg.data);
    }
  }
};

// 3. Send input
ws.send(new TextEncoder().encode('ls -la\r\n'));

// 4. Resize
await fetch(`http://localhost:8767/terminals/${pid}/resize`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ cols: 132, rows: 43 })
});

// 5. Terminate
await fetch(`http://localhost:8767/terminals/${pid}/terminate`, {
  method: 'POST'
});
```

### cURL

```bash
# Create
PID=$(curl -s -X POST http://localhost:8767/terminals \
  -H "Content-Type: application/json" \
  -d '{"cols":80,"rows":24}')

# Resize
curl -s -X POST "http://localhost:8767/terminals/$PID/resize" \
  -H "Content-Type: application/json" \
  -d '{"cols":132,"rows":43}'

# Terminate
curl -s -X POST "http://localhost:8767/terminals/$PID/terminate"
```

### Python

```python
import requests
import websocket

# Create
res = requests.post('http://localhost:8767/terminals',
    json={'cols': 80, 'rows': 24})
pid = res.text.strip()

# When --token is enabled, pass headers={'X-Dsterm-Loopback': token}
# to both HTTP requests; do not put the long-lived token in the WS URL.
ticket = requests.post(f'http://localhost:8767/terminals/{pid}/ticket').json()['ticket']

# Connect with the short-lived, PID-bound ticket
ws = websocket.WebSocket()
ws.connect(f'ws://localhost:8767/terminals/{pid}?ticket={ticket}')

# Send command
ws.send_binary(b'ls -la\r\n')

# Receive output
output = ws.recv()
print(output)

# Close
ws.close()
```

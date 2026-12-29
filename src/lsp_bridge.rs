//! Dedicated LSP process bridge.
//!
//! LSP processes outlive individual WebSocket connections. A single stdout
//! reader continuously drains Content-Length frames into a bounded queue;
//! that queue survives short disconnects and is handed to the next exclusive
//! WebSocket connection.
use crate::process_bridge::{self, ProcessSession, SpawnConfig};
use crate::proto_frame::encode_frame;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::{Buf, BytesMut};
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::ChildStdout;
use tokio::sync::{mpsc, Mutex, RwLock};
use tokio::task;

const OUTPUT_QUEUE_CAPACITY: usize = 512;
const RECONNECT_GRACE: Duration = Duration::from_secs(30);
const WEBSOCKET_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_LSP_HEADER_BYTES: usize = 8 * 1024;
const MAX_LSP_FRAME_BYTES: usize = 16 * 1024 * 1024;
const MAX_LSP_QUEUE_BYTES: usize = 16 * 1024 * 1024;

struct LspFrameDecoder {
    buffer: BytesMut,
    expected_length: Option<usize>,
}

impl LspFrameDecoder {
    fn new() -> Self {
        Self {
            buffer: BytesMut::new(),
            expected_length: None,
        }
    }

    fn feed(&mut self, bytes: &[u8]) -> Result<Vec<String>, String> {
        self.buffer.extend_from_slice(bytes);
        let mut messages = Vec::new();

        loop {
            if let Some(length) = self.expected_length {
                if self.buffer.len() < length {
                    break;
                }
                let payload = self.buffer.split_to(length);
                self.expected_length = None;
                let message = String::from_utf8(payload.to_vec())
                    .map_err(|error| format!("LSP payload is not UTF-8: {error}"))?;
                if message.is_empty() {
                    return Err("LSP frame payload is empty".to_string());
                }
                messages.push(message);
                continue;
            }

            let Some(header_end) = self
                .buffer
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
            else {
                if self.buffer.len() > MAX_LSP_HEADER_BYTES {
                    return Err("LSP frame header exceeds the configured limit".to_string());
                }
                break;
            };
            if header_end > MAX_LSP_HEADER_BYTES {
                return Err("LSP frame header exceeds the configured limit".to_string());
            }
            let header = std::str::from_utf8(&self.buffer[..header_end])
                .map_err(|error| format!("LSP frame header is not UTF-8: {error}"))?;
            let mut content_length = None;
            for line in header.split("\r\n") {
                if let Some((name, value)) = line.split_once(':') {
                    if name.trim().eq_ignore_ascii_case("content-length") {
                        if content_length.is_some() {
                            return Err(
                                "LSP frame contains duplicate Content-Length headers".to_string()
                            );
                        }
                        let parsed = value
                            .trim()
                            .parse::<usize>()
                            .map_err(|_| "LSP Content-Length is invalid".to_string())?;
                        if parsed == 0 || parsed > MAX_LSP_FRAME_BYTES {
                            return Err(format!(
                                "LSP Content-Length {parsed} is outside the allowed range"
                            ));
                        }
                        content_length = Some(parsed);
                    }
                }
            }
            let length =
                content_length.ok_or_else(|| "LSP frame is missing Content-Length".to_string())?;
            self.buffer.advance(header_end + 4);
            self.expected_length = Some(length);
        }

        Ok(messages)
    }
}

pub struct LspSession {
    process: Arc<ProcessSession>,
    output: Mutex<Option<mpsc::Receiver<String>>>,
    pending_output: Mutex<Option<String>>,
    queued_output_bytes: AtomicUsize,
    connected: AtomicBool,
    epoch: AtomicU64,
    frames_read: AtomicU64,
    frames_queued: AtomicU64,
    frames_dropped: AtomicU64,
    frames_forwarded: AtomicU64,
    frames_received: AtomicU64,
    connections: AtomicU64,
    disconnects: AtomicU64,
}

pub type LspRegistry = Arc<RwLock<HashMap<String, Arc<LspSession>>>>;

pub fn new_registry() -> LspRegistry {
    Arc::new(RwLock::new(HashMap::new()))
}

#[derive(Deserialize)]
struct StartRequest {
    id: String,
    command: String,
    #[serde(default)]
    args: Vec<String>,
    cwd: Option<String>,
    env: Option<HashMap<String, String>>,
}

#[derive(Deserialize)]
struct IdRequest {
    id: String,
}

#[derive(Deserialize, Default)]
struct KillRequest {
    id: Option<String>,
    all: Option<bool>,
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 80
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Build an additive, machine-readable HTTP error while preserving the
/// legacy string-valued `error` field consumed by existing clients.
fn lsp_error(
    code: &'static str,
    message: impl Into<String>,
    id: Option<&str>,
) -> Json<serde_json::Value> {
    let mut body = crate::api_error::body(code, message);
    if let Some(id) = id {
        body["id"] = serde_json::Value::String(id.to_string());
    }
    Json(body)
}

fn session_response(id: &str) -> serde_json::Value {
    let mut response = serde_json::json!({
        "id": id,
        "ws_path": format!("/lsp/{}", urlencoding::encode(id)),
    });
    if crate::terminal::auth_required() {
        response["ws_ticket"] = serde_json::Value::String(crate::lsp_ticket::issue(id));
    }
    response
}

async fn start_handler(
    State(registry): State<LspRegistry>,
    Json(req): Json<StartRequest>,
) -> impl IntoResponse {
    if !valid_id(&req.id) {
        return (
            StatusCode::BAD_REQUEST,
            lsp_error("invalid_session_id", "invalid session id", None),
        );
    }
    if registry.read().await.contains_key(&req.id) {
        return (
            StatusCode::CONFLICT,
            lsp_error("session_conflict", "session exists", Some(&req.id)),
        );
    }

    let process = match process_bridge::spawn_process(&SpawnConfig {
        command: req.command,
        args: req.args,
        cwd: req.cwd,
        env: req.env,
        stderr_target: "lsp_stderr",
        isolate_env: false,
    })
    .await
    {
        Ok(process) => process,
        Err((code, message)) => {
            return (
                StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                lsp_error("process_spawn_failed", message, Some(&req.id)),
            );
        }
    };

    let stdout = process.stdout.lock().await.take();
    let Some(stdout) = stdout else {
        process_bridge::kill_session(
            &process,
            crate::terminal::get_config().bridges.kill_timeout_secs,
        )
        .await;
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            lsp_error(
                "lsp_stdout_unavailable",
                "LSP stdout unavailable",
                Some(&req.id),
            ),
        );
    };

    let (sender, receiver) = mpsc::channel(OUTPUT_QUEUE_CAPACITY);
    let session = Arc::new(LspSession {
        process: process.clone(),
        output: Mutex::new(Some(receiver)),
        pending_output: Mutex::new(None),
        queued_output_bytes: AtomicUsize::new(0),
        connected: AtomicBool::new(false),
        epoch: AtomicU64::new(0),
        frames_read: AtomicU64::new(0),
        frames_queued: AtomicU64::new(0),
        frames_dropped: AtomicU64::new(0),
        frames_forwarded: AtomicU64::new(0),
        frames_received: AtomicU64::new(0),
        connections: AtomicU64::new(0),
        disconnects: AtomicU64::new(0),
    });
    {
        let mut sessions = registry.write().await;
        if sessions.contains_key(&req.id) {
            drop(sessions);
            process_bridge::kill_session(
                &process,
                crate::terminal::get_config().bridges.kill_timeout_secs,
            )
            .await;
            return (
                StatusCode::CONFLICT,
                lsp_error("session_conflict", "session exists", Some(&req.id)),
            );
        }
        sessions.insert(req.id.clone(), session.clone());
    }
    tracing::info!(
        session_id = %req.id,
        pid = process.pid,
        reconnect_grace_secs = RECONNECT_GRACE.as_secs(),
        output_queue_capacity = OUTPUT_QUEUE_CAPACITY,
        output_queue_byte_limit = MAX_LSP_QUEUE_BYTES,
        "LSP process session started"
    );
    spawn_stdout_reader(
        stdout,
        sender,
        session.clone(),
        req.id.clone(),
        registry.clone(),
    );
    // Also reap sessions whose first WebSocket connection never arrives.
    schedule_idle_cleanup(req.id.clone(), registry.clone(), session, 0);
    (StatusCode::OK, Json(session_response(&req.id)))
}

fn spawn_stdout_reader(
    mut stdout: ChildStdout,
    sender: mpsc::Sender<String>,
    session: Arc<LspSession>,
    id: String,
    registry: LspRegistry,
) {
    task::spawn(async move {
        let mut decoder = LspFrameDecoder::new();
        let mut buffer = [0u8; 8192];
        let mut frames_read: u64 = 0;
        loop {
            match stdout.read(&mut buffer).await {
                Ok(0) => {
                    tracing::warn!(session_id = %id, frames_read, "LSP process stdout closed");
                    break;
                }
                Ok(size) => match decoder.feed(&buffer[..size]) {
                    Ok(frames) => {
                        for frame in frames {
                            frames_read += 1;
                            session.frames_read.fetch_add(1, Ordering::Relaxed);
                            let frame_bytes = frame.len();
                            let queued_bytes = session
                                .queued_output_bytes
                                .fetch_add(frame_bytes, Ordering::AcqRel);
                            if queued_bytes.saturating_add(frame_bytes) > MAX_LSP_QUEUE_BYTES {
                                session
                                    .queued_output_bytes
                                    .fetch_sub(frame_bytes, Ordering::AcqRel);
                                session.frames_dropped.fetch_add(1, Ordering::Relaxed);
                                tracing::error!(
                                    session_id = %id,
                                    queued_bytes,
                                    frame_bytes,
                                    queue_byte_limit = MAX_LSP_QUEUE_BYTES,
                                    "LSP output byte limit exceeded; terminating session"
                                );
                                remove_and_kill(&registry, &id, &session).await;
                                return;
                            }
                            match sender.try_send(frame) {
                                Ok(()) => {
                                    session.frames_queued.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(mpsc::error::TrySendError::Full(frame)) => {
                                    session
                                        .queued_output_bytes
                                        .fetch_sub(frame.len(), Ordering::AcqRel);
                                    session.frames_dropped.fetch_add(1, Ordering::Relaxed);
                                    tracing::error!(
                                        session_id = %id,
                                        frames_read,
                                        queue_capacity = OUTPUT_QUEUE_CAPACITY,
                                        "LSP output queue full; terminating session"
                                    );
                                    remove_and_kill(&registry, &id, &session).await;
                                    return;
                                }
                                Err(mpsc::error::TrySendError::Closed(frame)) => {
                                    session
                                        .queued_output_bytes
                                        .fetch_sub(frame.len(), Ordering::AcqRel);
                                    session.frames_dropped.fetch_add(1, Ordering::Relaxed);
                                    tracing::warn!(
                                        session_id = %id,
                                        frames_read,
                                        "LSP output receiver closed"
                                    );
                                    remove_and_kill(&registry, &id, &session).await;
                                    return;
                                }
                            }
                        }
                    }
                    Err(error) => {
                        tracing::error!(
                            session_id = %id,
                            error = %error,
                            "invalid LSP frame from child; terminating session"
                        );
                        remove_and_kill(&registry, &id, &session).await;
                        return;
                    }
                },
                Err(error) => {
                    tracing::error!(
                        session_id = %id,
                        error = %error,
                        "failed reading LSP process stdout"
                    );
                    remove_and_kill(&registry, &id, &session).await;
                    return;
                }
            }
        }
        remove_and_kill(&registry, &id, &session).await;
    });
}

async fn remove_and_kill(registry: &LspRegistry, id: &str, session: &Arc<LspSession>) {
    let removed = {
        let mut sessions = registry.write().await;
        if sessions
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(current, session))
        {
            sessions.remove(id);
            true
        } else {
            false
        }
    };
    if removed {
        process_bridge::kill_session(
            &session.process,
            crate::terminal::get_config().bridges.kill_timeout_secs,
        )
        .await;
    }
}

async fn reconnect_handler(
    State(registry): State<LspRegistry>,
    Json(req): Json<IdRequest>,
) -> impl IntoResponse {
    if !valid_id(&req.id) {
        return (
            StatusCode::BAD_REQUEST,
            lsp_error("invalid_session_id", "invalid session id", None),
        );
    }
    {
        let sessions = registry.read().await;
        let Some(session) = sessions.get(&req.id) else {
            return (
                StatusCode::NOT_FOUND,
                lsp_error("session_not_found", "session not found", Some(&req.id)),
            );
        };
        if session.connected.load(Ordering::Acquire) {
            return (
                StatusCode::CONFLICT,
                lsp_error(
                    "session_already_connected",
                    "session already connected",
                    Some(&req.id),
                ),
            );
        }
    }
    // Issuing a one-time ticket is not a successful reconnect. Do not renew
    // the idle lease here: a client retry loop could otherwise keep a dead
    // process alive forever without ever completing the WebSocket handshake.
    // websocket_handler advances the epoch only after it has claimed the
    // exclusive connection, which safely cancels the existing idle reaper.
    (StatusCode::OK, Json(session_response(&req.id)))
}

async fn kill_handler(
    State(registry): State<LspRegistry>,
    body: Option<Json<KillRequest>>,
) -> impl IntoResponse {
    let req = body.map(|Json(body)| body).unwrap_or_default();
    if req.id.is_none() && req.all != Some(true) {
        return (
            StatusCode::BAD_REQUEST,
            lsp_error("missing_kill_target", "must provide id or all:true", None),
        );
    }
    let killed = if let Some(id) = req.id {
        let session = registry.write().await.remove(&id);
        if let Some(session) = session {
            process_bridge::kill_session(
                &session.process,
                crate::terminal::get_config().bridges.kill_timeout_secs,
            )
            .await;
            vec![id]
        } else {
            Vec::new()
        }
    } else {
        kill_all(
            &registry,
            crate::terminal::get_config().bridges.kill_timeout_secs,
        )
        .await
    };
    (StatusCode::OK, Json(serde_json::json!({"killed": killed})))
}

async fn websocket_handler(
    ws: WebSocketUpgrade,
    Path(id): Path<String>,
    State(registry): State<LspRegistry>,
) -> impl IntoResponse {
    let (session, claim_epoch) = {
        let sessions = registry.read().await;
        let Some(session) = sessions.get(&id).cloned() else {
            return (StatusCode::NOT_FOUND, "session not found").into_response();
        };
        if session.connected.swap(true, Ordering::AcqRel) {
            return (
                StatusCode::CONFLICT,
                "session already has an active WebSocket",
            )
                .into_response();
        }
        let epoch = session.epoch.fetch_add(1, Ordering::AcqRel) + 1;
        session.connections.fetch_add(1, Ordering::Relaxed);
        (session, epoch)
    };
    let receiver = session.output.lock().await.take();
    let Some(receiver) = receiver else {
        session.connected.store(false, Ordering::Release);
        let epoch = session.epoch.fetch_add(1, Ordering::AcqRel) + 1;
        schedule_idle_cleanup(id, registry, session, epoch);
        return (StatusCode::CONFLICT, "LSP output receiver is unavailable").into_response();
    };

    // The session is reserved before the HTTP upgrade completes so another
    // socket cannot race it. If the handshake never reaches on_upgrade, reap
    // the reservation rather than leaving connected=true with no pump task.
    let timeout_session = session.clone();
    let timeout_registry = registry.clone();
    let timeout_id = id.clone();
    task::spawn(async move {
        tokio::time::sleep(WEBSOCKET_HANDSHAKE_TIMEOUT).await;
        if timeout_session.connected.load(Ordering::Acquire)
            && timeout_session
                .epoch
                .compare_exchange(
                    claim_epoch,
                    claim_epoch + 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
        {
            tracing::warn!(
                session_id = %timeout_id,
                handshake_timeout_secs = WEBSOCKET_HANDSHAKE_TIMEOUT.as_secs(),
                "LSP WebSocket handshake did not complete; terminating reserved session"
            );
            timeout_session.connected.store(false, Ordering::Release);
            remove_and_kill(&timeout_registry, &timeout_id, &timeout_session).await;
        }
    });

    ws.on_upgrade(move |socket| async move {
        // A delayed upgrade must not revive a session already reaped by the
        // handshake timeout. The atomic epoch check races safely with the
        // timeout task's invalidation above.
        if session
            .epoch
            .compare_exchange(
                claim_epoch,
                claim_epoch + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            tracing::warn!(session_id = %id, "ignoring a WebSocket upgrade after its session reservation expired");
            return;
        }
        lsp_pump(socket, id, registry, session, receiver).await;
    })
}

async fn lsp_pump(
    socket: WebSocket,
    id: String,
    registry: LspRegistry,
    session: Arc<LspSession>,
    mut output: mpsc::Receiver<String>,
) {
    let (mut ws_send, mut ws_recv) = socket.split();
    let mut frames_forwarded: u64 = 0;
    let mut frames_received: u64 = 0;
    let mut process_ended = false;

    // A frame removed from the queue but not accepted by the WebSocket is
    // retained separately and replayed before later queued frames.
    let pending = session.pending_output.lock().await.take();
    let mut pending_send_failed = false;
    if let Some(frame) = pending {
        let frame_bytes = frame.len();
        if ws_send
            .send(Message::Text(frame.clone().into()))
            .await
            .is_err()
        {
            *session.pending_output.lock().await = Some(frame);
            pending_send_failed = true;
            tracing::warn!(
                session_id = %id,
                "retaining an unsent LSP frame for the next WebSocket connection"
            );
        } else {
            session
                .queued_output_bytes
                .fetch_sub(frame_bytes, Ordering::AcqRel);
            frames_forwarded += 1;
            session.frames_forwarded.fetch_add(1, Ordering::Relaxed);
        }
    }

    if !pending_send_failed {
        loop {
            tokio::select! {
                incoming = ws_recv.next() => match incoming {
                    Some(Ok(Message::Text(text))) => {
                        let frame = encode_frame(&text);
                        let mut stdin = session.process.stdin.lock().await;
                        if stdin.write_all(&frame).await.is_err() || stdin.flush().await.is_err() {
                            break;
                        }
                        frames_received += 1;
                        session.frames_received.fetch_add(1, Ordering::Relaxed);
                    }
                    Some(Ok(Message::Binary(bytes))) => {
                        if let Ok(text) = std::str::from_utf8(&bytes) {
                            let frame = encode_frame(text);
                            let mut stdin = session.process.stdin.lock().await;
                            if stdin.write_all(&frame).await.is_err()
                                || stdin.flush().await.is_err()
                            {
                                break;
                            }
                            frames_received += 1;
                            session.frames_received.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if ws_send.send(Message::Pong(payload)).await.is_err() { break; }
                    }
                    Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                },
                frame = output.recv() => match frame {
                    Some(frame) => {
                        let frame_bytes = frame.len();
                        if ws_send.send(Message::Text(frame.clone().into())).await.is_err() {
                            *session.pending_output.lock().await = Some(frame);
                            tracing::warn!(
                                session_id = %id,
                                "retaining an unsent LSP frame for the next WebSocket connection"
                            );
                            break;
                        }
                        session.queued_output_bytes.fetch_sub(frame_bytes, Ordering::AcqRel);
                        frames_forwarded += 1;
                        session.frames_forwarded.fetch_add(1, Ordering::Relaxed);
                    }
                    None => {
                        process_ended = true;
                        break;
                    }
                }
            }
        }
    }
    if process_ended {
        let removed = {
            let mut sessions = registry.write().await;
            if sessions
                .get(&id)
                .is_some_and(|current| Arc::ptr_eq(current, &session))
            {
                sessions.remove(&id);
                true
            } else {
                false
            }
        };
        if removed {
            tracing::warn!(session_id = %id, frames_received, frames_forwarded,
                "LSP process exited; removing session");
            process_bridge::kill_session(
                &session.process,
                crate::terminal::get_config().bridges.kill_timeout_secs,
            )
            .await;
        }
        return;
    }
    session.disconnects.fetch_add(1, Ordering::Relaxed);
    tracing::info!(
        session_id = %id,
        connection_number = session.connections.load(Ordering::Relaxed),
        disconnect_count = session.disconnects.load(Ordering::Relaxed),
        frames_read_total = session.frames_read.load(Ordering::Relaxed),
        frames_queued_total = session.frames_queued.load(Ordering::Relaxed),
        frames_dropped_total = session.frames_dropped.load(Ordering::Relaxed),
        queued_output_bytes = session.queued_output_bytes.load(Ordering::Relaxed),
        frames_forwarded_total = session.frames_forwarded.load(Ordering::Relaxed),
        frames_received_total = session.frames_received.load(Ordering::Relaxed),
        connection_frames_received = frames_received,
        connection_frames_forwarded = frames_forwarded,
        "LSP WebSocket detached; retaining process for reconnect grace period"
    );
    *session.output.lock().await = Some(output);
    session.connected.store(false, Ordering::Release);
    let epoch = session.epoch.fetch_add(1, Ordering::AcqRel) + 1;
    schedule_idle_cleanup(id, registry, session, epoch);
}

fn schedule_idle_cleanup(id: String, registry: LspRegistry, session: Arc<LspSession>, epoch: u64) {
    task::spawn(async move {
        tokio::time::sleep(RECONNECT_GRACE).await;
        let removed = {
            let mut sessions = registry.write().await;
            let still_idle = !session.connected.load(Ordering::Acquire)
                && session.epoch.load(Ordering::Acquire) == epoch;
            if still_idle
                && sessions
                    .get(&id)
                    .is_some_and(|current| Arc::ptr_eq(current, &session))
            {
                sessions.remove(&id);
                true
            } else {
                false
            }
        };
        if removed {
            tracing::info!(
                session_id = %id,
                grace_seconds = RECONNECT_GRACE.as_secs(),
                "reaping idle LSP session"
            );
            process_bridge::kill_session(
                &session.process,
                crate::terminal::get_config().bridges.kill_timeout_secs,
            )
            .await;
        }
    });
}

pub async fn kill_all(registry: &LspRegistry, timeout_secs: u64) -> Vec<String> {
    let sessions = {
        let mut map = registry.write().await;
        std::mem::take(&mut *map)
    };
    let mut ids = Vec::with_capacity(sessions.len());
    for (id, session) in sessions {
        process_bridge::kill_session(&session.process, timeout_secs).await;
        ids.push(id);
    }
    ids
}

pub fn lsp_routes() -> Router<LspRegistry> {
    Router::new()
        .route("/lsp/start", post(start_handler))
        .route("/lsp/reconnect", post(reconnect_handler))
        .route("/lsp/kill", post(kill_handler))
        .route("/lsp/{id}", get(websocket_handler))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_decoder_handles_fragmented_and_coalesced_messages() {
        let mut decoder = LspFrameDecoder::new();
        let wire = b"Content-Length: 2\r\n\r\n{}Content-Length: 2\r\n\r\n[]";
        assert!(decoder.feed(&wire[..12]).unwrap().is_empty());
        assert_eq!(
            decoder.feed(&wire[12..]).unwrap(),
            vec!["{}".to_string(), "[]".to_string()]
        );
    }

    #[test]
    fn frame_decoder_rejects_missing_or_duplicate_content_length() {
        let mut missing = LspFrameDecoder::new();
        assert!(missing.feed(b"X-Test: 1\r\n\r\n{}").is_err());

        let mut duplicate = LspFrameDecoder::new();
        assert!(duplicate
            .feed(b"Content-Length: 2\r\ncontent-length: 2\r\n\r\n{}")
            .is_err());
    }

    #[test]
    fn only_one_websocket_can_claim_a_session() {
        let connected = AtomicBool::new(false);
        assert!(!connected.swap(true, Ordering::AcqRel));
        assert!(connected.swap(true, Ordering::AcqRel));
        connected.store(false, Ordering::Release);
        assert!(!connected.swap(true, Ordering::AcqRel));
    }

    #[test]
    fn reconnect_epoch_invalidates_an_old_idle_cleanup() {
        let epoch = AtomicU64::new(4);
        let idle_epoch = epoch.fetch_add(1, Ordering::AcqRel) + 1;
        epoch.fetch_add(1, Ordering::AcqRel); // a new connection claims the session
        assert_ne!(epoch.load(Ordering::Acquire), idle_epoch);
    }

    #[tokio::test]
    async fn output_queue_is_bounded_and_reports_overflow() {
        let (sender, _receiver) = mpsc::channel(1);
        assert!(sender.try_send("first".to_string()).is_ok());
        assert!(matches!(
            sender.try_send("second".to_string()),
            Err(mpsc::error::TrySendError::Full(_))
        ));
    }

    #[test]
    fn session_ids_are_strictly_validated() {
        assert!(valid_id("acode-dart-1"));
        assert!(!valid_id(""));
        assert!(!valid_id("../escape"));
        assert!(!valid_id("session?ticket=x"));
        assert!(!valid_id(&"x".repeat(81)));
    }
}

#[cfg(test)]
mod api_error_tests {
    use super::*;

    #[test]
    fn lsp_error_keeps_legacy_message_and_adds_stable_code() {
        let Json(body) = lsp_error("session_not_found", "session not found", Some("dart-lsp"));
        assert_eq!(body["error"], "session not found");
        assert_eq!(body["code"], "session_not_found");
        assert_eq!(body["id"], "dart-lsp");
        assert!(body["error"].is_string());
    }

    #[test]
    fn lsp_error_can_omit_optional_session_id() {
        let Json(body) = lsp_error("invalid_session_id", "invalid session id", None);
        assert_eq!(body["error"], "invalid session id");
        assert_eq!(body["code"], "invalid_session_id");
        assert!(body.get("id").is_none());
    }
}


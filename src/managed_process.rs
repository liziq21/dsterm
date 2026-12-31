//! Generic shell-free process manager for long-running IDE tools.
//! WebSocket attachment is observational: disconnecting a client never kills
//! the child. Output is retained in a bounded replay buffer for reconnects.

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, Query, State,
    },
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, VecDeque},
    process::Stdio,
    sync::{Arc, Mutex as StdMutex, OnceLock},
    time::{Duration, Instant},
};
use tokio::{
    io::AsyncReadExt,
    process::Command,
    sync::{broadcast, Mutex, RwLock},
};

const OUTPUT_CAPACITY: usize = 512;
const OUTPUT_HISTORY_BYTES: usize = 1024 * 1024;
const OUTPUT_CHUNK_BYTES: usize = 8192;

#[derive(Clone, Serialize)]
struct ProcessEvent {
    r#type: &'static str,
    id: String,
    seq: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    exit: Option<ExitInfo>,
}

#[derive(Clone, Serialize)]
struct ExitInfo {
    exit_code: Option<i32>,
    signal: Option<i32>,
    finished_at_ms: u128,
}

struct ProcessSession {
    id: String,
    pid: u32,
    exit: Mutex<Option<ExitInfo>>,
    events: broadcast::Sender<ProcessEvent>,
    history: Mutex<VecDeque<ProcessEvent>>,
    history_bytes: Mutex<usize>,
    next_seq: Mutex<u64>,
}

type Registry = Arc<RwLock<HashMap<String, Arc<ProcessSession>>>>;

const STREAM_TICKET_TTL: Duration = Duration::from_secs(30);

struct StreamTicket {
    id: String,
    expires_at: Instant,
}

static STREAM_TICKETS: OnceLock<StdMutex<HashMap<String, StreamTicket>>> = OnceLock::new();

fn stream_tickets() -> &'static StdMutex<HashMap<String, StreamTicket>> {
    STREAM_TICKETS.get_or_init(|| StdMutex::new(HashMap::new()))
}

/// Mint a short-lived, single-use ticket for a browser process-output stream.
fn issue_stream_ticket(id: &str) -> String {
    let ticket = uuid::Uuid::new_v4().simple().to_string();
    let now = Instant::now();
    let mut tickets = stream_tickets()
        .lock()
        .expect("process stream ticket store poisoned");
    tickets.retain(|_, record| record.expires_at > now);
    tickets.insert(
        ticket.clone(),
        StreamTicket {
            id: id.to_owned(),
            expires_at: now + STREAM_TICKET_TTL,
        },
    );
    ticket
}

/// Consume a ticket only for its matching process stream.
pub fn consume_stream_ticket(id: &str, ticket: &str) -> bool {
    let now = Instant::now();
    let mut tickets = stream_tickets()
        .lock()
        .expect("process stream ticket store poisoned");
    let Some(record) = tickets.get(ticket) else {
        return false;
    };
    if record.expires_at <= now {
        tickets.remove(ticket);
        return false;
    }
    if record.id != id {
        return false;
    }
    tickets.remove(ticket);
    true
}

static REGISTRY: OnceLock<Registry> = OnceLock::new();

fn registry() -> Registry {
    REGISTRY
        .get_or_init(|| Arc::new(RwLock::new(HashMap::new())))
        .clone()
}

#[derive(Clone)]
struct ProcessState {
    registry: Registry,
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

#[derive(Deserialize, Default)]
struct StreamQuery {
    after: Option<u64>,
}

#[derive(Serialize)]
struct StartResponse {
    id: String,
    pid: u32,
    state: &'static str,
}

#[derive(Serialize)]
struct ProcessStatus {
    id: String,
    pid: u32,
    state: &'static str,
    exit: Option<ExitInfo>,
}

#[derive(Serialize)]
struct ErrorResponse {
    error: String,
    code: &'static str,
}

fn error(
    status: StatusCode,
    code: &'static str,
    message: impl Into<String>,
) -> axum::response::Response {
    (
        status,
        Json(ErrorResponse {
            error: message.into(),
            code,
        }),
    )
        .into_response()
}

async fn publish(session: &ProcessSession, event: ProcessEvent) {
    let size = event.data.as_ref().map_or(0, String::len);
    let mut history = session.history.lock().await;
    let mut bytes = session.history_bytes.lock().await;
    history.push_back(event.clone());
    *bytes += size;
    while *bytes > OUTPUT_HISTORY_BYTES {
        if let Some(old) = history.pop_front() {
            *bytes = bytes.saturating_sub(old.data.as_ref().map_or(0, String::len));
        } else {
            break;
        }
    }
    drop(bytes);
    drop(history);
    let _ = session.events.send(event);
}

async fn next_event(
    session: &ProcessSession,
    stream: Option<&'static str>,
    data: Option<String>,
    exit: Option<ExitInfo>,
    kind: &'static str,
) {
    let mut seq = session.next_seq.lock().await;
    *seq += 1;
    let event = ProcessEvent {
        r#type: kind,
        id: session.id.clone(),
        seq: *seq,
        stream,
        data,
        exit,
    };
    publish(session, event).await;
    drop(seq);
}

async fn read_pipe<R>(mut reader: R, session: Arc<ProcessSession>, stream: &'static str)
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    let mut buf = vec![0u8; OUTPUT_CHUNK_BYTES];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                next_event(
                    &session,
                    Some(stream),
                    Some(String::from_utf8_lossy(&buf[..n]).into_owned()),
                    None,
                    "output",
                )
                .await
            }
        }
    }
}

async fn start(
    State(state): State<ProcessState>,
    Json(req): Json<StartRequest>,
) -> axum::response::Response {
    if req.id.trim().is_empty() || req.id.len() > 128 || req.id.chars().any(char::is_control) {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_process_id",
            "id must be 1-128 printable characters",
        );
    }
    if req.command.trim().is_empty() {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_command",
            "command must not be empty",
        );
    }
    if state.registry.read().await.contains_key(&req.id) {
        return error(
            StatusCode::CONFLICT,
            "process_conflict",
            "process id already exists",
        );
    }

    // Never invoke a shell: command and argv remain separate all the way to exec.
    let mut command = Command::new(&req.command);
    command
        .args(&req.args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(cwd) = &req.cwd {
        command.current_dir(cwd);
    }
    if let Some(env) = &req.env {
        command.envs(env);
    }
    #[cfg(unix)]
    command.process_group(0);

    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(e) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "process_spawn_failed",
                e.to_string(),
            )
        }
    };
    let Some(pid) = child.id() else {
        let _ = child.start_kill();
        return error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "process_pid_unavailable",
            "spawned process has no PID",
        );
    };
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let (events, _) = broadcast::channel(OUTPUT_CAPACITY);
    let session = Arc::new(ProcessSession {
        id: req.id.clone(),
        pid,
        exit: Mutex::new(None),
        events,
        history: Mutex::new(VecDeque::new()),
        history_bytes: Mutex::new(0),
        next_seq: Mutex::new(0),
    });

    // A second check closes the concurrent-start race. If it loses, kill the
    // process group before returning rather than orphaning the just-spawned child.
    {
        let mut registry = state.registry.write().await;
        if registry.contains_key(&req.id) {
            #[cfg(unix)]
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
            let _ = child.start_kill();
            return error(
                StatusCode::CONFLICT,
                "process_conflict",
                "process id already exists",
            );
        }
        registry.insert(req.id.clone(), session.clone());
    }

    let mut readers = Vec::with_capacity(2);
    if let Some(stdout) = stdout {
        readers.push(tokio::spawn(read_pipe(stdout, session.clone(), "stdout")));
    }
    if let Some(stderr) = stderr {
        readers.push(tokio::spawn(read_pipe(stderr, session.clone(), "stderr")));
    }

    let waiter = session.clone();
    let registry_for_reap = state.registry.clone();
    tokio::spawn(async move {
        let result = child.wait().await;
        // Drain both pipes before publishing exit so clients never observe an
        // exit event ahead of output already written by the child.
        for reader in readers {
            let _ = reader.await;
        }
        let (exit_code, signal) = match result {
            Ok(status) => {
                #[cfg(unix)]
                {
                    use std::os::unix::process::ExitStatusExt;
                    (status.code(), status.signal())
                }
                #[cfg(not(unix))]
                {
                    (status.code(), None)
                }
            }
            Err(_) => (None, None),
        };
        let info = ExitInfo {
            exit_code,
            signal,
            finished_at_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
        };
        *waiter.exit.lock().await = Some(info.clone());
        next_event(&waiter, None, None, Some(info), "exit").await;
        tokio::time::sleep(Duration::from_secs(600)).await;
        let mut registry = registry_for_reap.write().await;
        if registry
            .get(&waiter.id)
            .is_some_and(|current| Arc::ptr_eq(current, &waiter))
        {
            registry.remove(&waiter.id);
        }
    });

    (
        StatusCode::OK,
        Json(StartResponse {
            id: req.id,
            pid,
            state: "running",
        }),
    )
        .into_response()
}

async fn status(
    State(state): State<ProcessState>,
    Path(id): Path<String>,
) -> axum::response::Response {
    let Some(session) = state.registry.read().await.get(&id).cloned() else {
        return error(
            StatusCode::NOT_FOUND,
            "process_not_found",
            "process not found",
        );
    };
    let exit = session.exit.lock().await.clone();
    (
        StatusCode::OK,
        Json(ProcessStatus {
            id: session.id.clone(),
            pid: session.pid,
            state: if exit.is_some() { "exited" } else { "running" },
            exit,
        }),
    )
        .into_response()
}

async fn kill(
    State(state): State<ProcessState>,
    Path(id): Path<String>,
) -> axum::response::Response {
    let Some(session) = state.registry.read().await.get(&id).cloned() else {
        return error(
            StatusCode::NOT_FOUND,
            "process_not_found",
            "process not found",
        );
    };
    // Do not signal a historical PID/PGID after its complete process session
    // has exited: the numeric identifier may eventually be reused by the OS.
    if session.exit.lock().await.is_some() {
        return (
            StatusCode::OK,
            Json(serde_json::json!({"id":id,"terminated":false,"state":"exited"})),
        )
            .into_response();
    }
    #[cfg(unix)]
    unsafe {
        libc::kill(-(session.pid as i32), libc::SIGTERM);
    }
    #[cfg(windows)]
    {
        let _ = tokio::process::Command::new("taskkill")
            .args(["/PID", &session.pid.to_string(), "/T", "/F"])
            .status()
            .await;
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while session.exit.lock().await.is_none() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    // The leader can exit while descendants keep the process group alive.
    // Always sweep the group after its grace period, even when the leader
    // already has an exit status.
    #[cfg(unix)]
    unsafe {
        libc::kill(-(session.pid as i32), libc::SIGKILL);
    }
    (
        StatusCode::OK,
        Json(serde_json::json!({"id":id,"terminated":true,"state":"stopping"})),
    )
        .into_response()
}

async fn create_stream_ticket(
    State(state): State<ProcessState>,
    Path(id): Path<String>,
) -> axum::response::Response {
    if !state.registry.read().await.contains_key(&id) {
        return error(
            StatusCode::NOT_FOUND,
            "process_not_found",
            "process not found",
        );
    }
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "id": id,
            "ticket": issue_stream_ticket(&id),
            "expires_in": STREAM_TICKET_TTL.as_secs(),
        })),
    )
        .into_response()
}

async fn stream(
    ws: WebSocketUpgrade,
    State(state): State<ProcessState>,
    Path(id): Path<String>,
    Query(query): Query<StreamQuery>,
) -> axum::response::Response {
    let Some(session) = state.registry.read().await.get(&id).cloned() else {
        return (StatusCode::NOT_FOUND, "process not found").into_response();
    };
    ws.on_upgrade(move |socket| stream_socket(socket, session, query.after.unwrap_or(0)))
        .into_response()
}

async fn stream_socket(socket: WebSocket, session: Arc<ProcessSession>, after: u64) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = session.events.subscribe();
    let history = session
        .history
        .lock()
        .await
        .iter()
        .filter(|event| event.seq > after)
        .cloned()
        .collect::<Vec<_>>();
    let mut last_sent = after;
    for event in history {
        last_sent = last_sent.max(event.seq);
        if sender
            .send(Message::Text(
                serde_json::to_string(&event).unwrap_or_default().into(),
            ))
            .await
            .is_err()
        {
            return;
        }
    }
    loop {
        tokio::select! {
            event = rx.recv() => match event {
                Ok(event) => { if event.seq <= last_sent { continue; } last_sent = event.seq; if sender.send(Message::Text(serde_json::to_string(&event).unwrap_or_default().into())).await.is_err() { break; } },
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    let replay = session.history.lock().await.iter().filter(|event| event.seq > last_sent).cloned().collect::<Vec<_>>();
                    for event in replay {
                        last_sent = last_sent.max(event.seq);
                        if sender.send(Message::Text(serde_json::to_string(&event).unwrap_or_default().into())).await.is_err() { return; }
                    }
                }
                Err(broadcast::error::RecvError::Closed) => break,
            },
            msg = receiver.next() => match msg {
                Some(Ok(Message::Ping(data))) => { if sender.send(Message::Pong(data)).await.is_err() { break; } },
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                _ => {}
            }
        }
    }
}

pub async fn shutdown_all() {
    let candidates = registry()
        .read()
        .await
        .values()
        .cloned()
        .collect::<Vec<_>>();
    let mut sessions = Vec::with_capacity(candidates.len());
    for session in candidates {
        if session.exit.lock().await.is_none() {
            sessions.push(session);
        }
    }
    for session in &sessions {
        #[cfg(unix)]
        unsafe {
            libc::kill(-(session.pid as i32), libc::SIGTERM);
        }
        #[cfg(windows)]
        {
            let _ = tokio::process::Command::new("taskkill")
                .args(["/PID", &session.pid.to_string(), "/T"])
                .status()
                .await;
        }
    }
    // One shared grace period avoids shutdown latency growing linearly with
    // the number of managed processes.
    tokio::time::sleep(Duration::from_secs(2)).await;
    for session in &sessions {
        #[cfg(unix)]
        unsafe {
            libc::kill(-(session.pid as i32), libc::SIGKILL);
        }
        #[cfg(windows)]
        {
            let _ = tokio::process::Command::new("taskkill")
                .args(["/PID", &session.pid.to_string(), "/T", "/F"])
                .status()
                .await;
        }
    }
}

pub fn routes() -> Router {
    let state = ProcessState {
        registry: registry(),
    };
    Router::new()
        .route("/process/start", post(start))
        .route("/process/{id}", get(status))
        .route("/process/{id}/stream", get(stream))
        .route("/process/{id}/ticket", post(create_stream_ticket))
        .route("/process/{id}/kill", post(kill))
        .with_state(state)
}

#[cfg(test)]
mod stream_ticket_tests {
    use super::*;

    #[test]
    fn ticket_is_process_bound_and_single_use() {
        let id = format!("process-{}", uuid::Uuid::new_v4());
        let other = format!("other-{}", uuid::Uuid::new_v4());
        let ticket = issue_stream_ticket(&id);
        assert!(!consume_stream_ticket(&other, &ticket));
        assert!(consume_stream_ticket(&id, &ticket));
        assert!(!consume_stream_ticket(&id, &ticket));
    }

    #[test]
    fn unknown_ticket_is_rejected() {
        assert!(!consume_stream_ticket("process", "not-a-ticket"));
    }
}

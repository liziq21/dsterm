//! Short-lived, single-use credentials for browser terminal WebSocket clients.
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const TICKET_TTL: Duration = Duration::from_secs(30);

struct TicketRecord {
    pid: u32,
    expires_at: Instant,
}
static TICKETS: OnceLock<Mutex<HashMap<String, TicketRecord>>> = OnceLock::new();

fn store() -> &'static Mutex<HashMap<String, TicketRecord>> {
    TICKETS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Mint an unguessable ticket scoped to one active terminal PID.
pub fn issue(pid: u32) -> String {
    let ticket = uuid::Uuid::new_v4().simple().to_string();
    let now = Instant::now();
    let mut tickets = store().lock().expect("terminal ticket store poisoned");
    tickets.retain(|_, record| record.expires_at > now);
    tickets.insert(
        ticket.clone(),
        TicketRecord {
            pid,
            expires_at: now + TICKET_TTL,
        },
    );
    ticket
}

/// Atomically consume a ticket for its matching terminal PID.
pub fn consume(pid: u32, ticket: &str) -> bool {
    let now = Instant::now();
    let mut tickets = store().lock().expect("terminal ticket store poisoned");
    let Some(record) = tickets.get(ticket) else {
        return false;
    };
    if record.expires_at <= now {
        tickets.remove(ticket);
        return false;
    }
    if record.pid != pid {
        return false;
    }
    tickets.remove(ticket);
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ticket_is_pid_bound_and_single_use() {
        let pid = std::process::id();
        let ticket = issue(pid);
        assert!(!consume(pid.saturating_add(1), &ticket));
        assert!(consume(pid, &ticket));
        assert!(!consume(pid, &ticket));
    }

    #[test]
    fn unknown_ticket_is_rejected() {
        assert!(!consume(std::process::id(), "not-a-ticket"));
    }
}

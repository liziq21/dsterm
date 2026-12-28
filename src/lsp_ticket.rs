//! Short-lived, single-use credentials for browser WebSocket LSP clients.
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const TICKET_TTL: Duration = Duration::from_secs(30);

struct TicketRecord {
    session_id: String,
    expires_at: Instant,
}

static TICKETS: OnceLock<Mutex<HashMap<String, TicketRecord>>> = OnceLock::new();

fn store() -> &'static Mutex<HashMap<String, TicketRecord>> {
    TICKETS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Mint an unguessable ticket scoped to one LSP session.
pub fn issue(session_id: &str) -> String {
    let ticket = uuid::Uuid::new_v4().simple().to_string();
    let now = Instant::now();
    let mut tickets = store().lock().expect("LSP ticket store poisoned");
    tickets.retain(|_, record| record.expires_at > now);
    tickets.insert(
        ticket.clone(),
        TicketRecord {
            session_id: session_id.to_owned(),
            expires_at: now + TICKET_TTL,
        },
    );
    ticket
}

/// Atomically consume a ticket for its matching session.
pub fn consume(session_id: &str, ticket: &str) -> bool {
    let now = Instant::now();
    let mut tickets = store().lock().expect("LSP ticket store poisoned");
    let Some(record) = tickets.get(ticket) else {
        return false;
    };
    if record.expires_at <= now {
        tickets.remove(ticket);
        return false;
    }
    if record.session_id != session_id {
        return false;
    }
    tickets.remove(ticket);
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ticket_is_session_bound_and_single_use() {
        let id = format!("ticket-test-{}", uuid::Uuid::new_v4());
        let other = format!("other-{}", uuid::Uuid::new_v4());
        let ticket = issue(&id);
        assert!(!consume(&other, &ticket));
        assert!(consume(&id, &ticket));
        assert!(!consume(&id, &ticket));
    }

    #[test]
    fn unknown_ticket_is_rejected() {
        assert!(!consume("session", "not-a-ticket"));
    }
}

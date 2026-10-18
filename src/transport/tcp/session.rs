//! Connection-scoped sessions: a client picks its session_id via
//! SessionHello; it is bound to the socket until close. The registry only
//! enforces global uniqueness so two sockets cannot claim the same id.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::sync::OnceLock;

#[derive(Default)]
pub struct SessionRegistry {
    inner: Mutex<HashSet<Arc<str>>>,
}

impl SessionRegistry {
    pub fn register(&self, session_id: &str) -> bool {
        self.inner.lock().unwrap().insert(Arc::from(session_id))
    }

    pub fn unregister(&self, session_id: &str) {
        self.inner.lock().unwrap().remove(session_id);
    }
}

/// Per-connection session handle. `id` is set exactly once by the inline
/// SessionHello handler, then read concurrently by spawned dispatch tasks.
#[derive(Clone, Default)]
pub struct ConnSession {
    id: Arc<OnceLock<Arc<str>>>,
}

impl ConnSession {
    pub fn bind(&self, id: Arc<str>) -> Result<(), Arc<str>> {
        self.id.set(id)
    }

    pub fn bound(&self) -> Option<&str> {
        self.id.get().map(|id| id.as_ref())
    }
}

/// Every session-scoped op must carry the id bound to this connection.
pub fn require<'a>(conn: &'a ConnSession, requested: &str) -> Result<&'a str, SessionErr> {
    match conn.bound() {
        Some(bound) if bound == requested => Ok(bound),
        _ => Err(SessionErr::NoSession),
    }
}

pub enum SessionErr {
    NoSession,
    Duplicate,
    AlreadyBound,
}

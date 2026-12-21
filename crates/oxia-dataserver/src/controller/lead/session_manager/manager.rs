// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The session manager, which keeps the sessions of a term alive, and its metrics.

use std::collections::{BTreeSet, HashMap};
use std::rc::Rc;
use std::time::Duration;

use crate::controller::lead::session_manager::{MAX_SESSION_TIMEOUT, MIN_SESSION_TIMEOUT};
use oxia_error::ProtocolError;
use oxia_metrics::{Counter, KeyValue, Unit, UpDownCounter, new_counter, new_up_down_counter};
use oxia_rt::Instant;

use super::read::StoredSessions;
use crate::controller::lead::session::Session;

/// Why a call to the session manager fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SessionError {
    /// The timeout of a new session is out of bounds, as Go's
    /// `ErrInvalidSessionTimeout`: `INVALID_ARGUMENT`.
    #[error("timeoutMs={timeout_ms}: {}", ProtocolError::InvalidSessionTimeout)]
    InvalidSessionTimeout {
        /// The timeout that the client asked for, in milliseconds.
        timeout_ms: u32,
    },
    /// No live session has the id, as Go's `ErrSessionNotFound`: `NOT_FOUND`.
    #[error("{}", ProtocolError::SessionNotFound)]
    SessionNotFound,
    /// The manager is stopped, by a new term or the close of the shard, as
    /// Go's `ErrNodeIsNotLeader`: `ABORTED`, which the clients retry on the
    /// leader of the shard.
    #[error("{}", ProtocolError::NodeIsNotLeader)]
    NodeIsNotLeader,
}

/// The status of the error, as Go's `IntoGrpcStatusError` gives it: the code
/// and the reason of its protocol error, with its own text.
impl From<SessionError> for oxia_error::Status {
    fn from(error: SessionError) -> Self {
        let protocol = match error {
            SessionError::InvalidSessionTimeout { .. } => ProtocolError::InvalidSessionTimeout,
            SessionError::SessionNotFound => ProtocolError::SessionNotFound,
            SessionError::NodeIsNotLeader => ProtocolError::NodeIsNotLeader,
        };
        protocol.status(error.to_string(), None)
    }
}

/// Checks the timeout of a new session, `timeout_ms`, against the bounds of
/// the timeouts, as Go's `createSession` does.
pub fn validate_session_timeout(timeout_ms: u32) -> Result<(), SessionError> {
    let timeout = Duration::from_millis(u64::from(timeout_ms));
    if timeout > MAX_SESSION_TIMEOUT || timeout < MIN_SESSION_TIMEOUT {
        return Err(SessionError::InvalidSessionTimeout { timeout_ms });
    }
    Ok(())
}

/// The sessions of the leader of a shard, for a term, as Go's
/// `sessionManager`: it keeps them alive, and queues them by their deadline
/// for the task that expires them. The leader owns it, on the core of the
/// shard, and stops it when the term ends. It reads no clock: the times are
/// those that the caller passes.
#[derive(Debug)]
pub struct SessionManager {
    /// The live sessions, by id.
    pub(in crate::controller::lead) sessions: HashMap<i64, Rc<Session>>,
    /// The expiry queue: the live sessions that the expiry task didn't take
    /// out, by the deadline with which they were queued, their `queued_at`,
    /// then by id.
    pub(in crate::controller::lead) queue: BTreeSet<(Instant, i64)>,
    /// Whether the term ended, or the shard closed.
    pub(in crate::controller::lead) stopped: bool,
    pub(in crate::controller::lead) metrics: SessionMetrics,
}

/// What the manager records of the sessions, as Go's `sessionManager`.
#[derive(Debug)]
pub(in crate::controller::lead) struct SessionMetrics {
    pub(in crate::controller::lead) created: Counter,
    pub(in crate::controller::lead) closed: Counter,
    pub(in crate::controller::lead) expired: Counter,
    pub(in crate::controller::lead) active: UpDownCounter,
}

impl SessionMetrics {
    fn new(labels: &[KeyValue]) -> Self {
        SessionMetrics {
            created: new_counter(
                "oxia_server_sessions_created_count",
                "The total number of sessions created",
                Unit::NONE,
                labels,
            ),
            closed: new_counter(
                "oxia_server_sessions_closed_count",
                "The total number of sessions closed",
                Unit::NONE,
                labels,
            ),
            expired: new_counter(
                "oxia_server_sessions_expired_count",
                "The total number of sessions expired",
                Unit::NONE,
                labels,
            ),
            active: new_up_down_counter(
                "oxia_server_session_active_count",
                "The number of sessions currently active",
                Unit::NONE,
                labels,
            ),
        }
    }
}

impl SessionManager {
    /// A manager without sessions, whose metrics have `labels`: those of
    /// its shard.
    #[must_use]
    pub fn new(labels: &[KeyValue]) -> Self {
        SessionManager {
            sessions: HashMap::new(),
            queue: BTreeSet::new(),
            stopped: false,
            metrics: SessionMetrics::new(labels),
        }
    }

    /// Keeps the session `id` alive, at `now`: its deadline moves to `now`
    /// plus its timeout. Allocates nothing.
    pub fn keep_alive(&self, id: i64, now: Instant) -> Result<(), SessionError> {
        self.get_session(id)?.heartbeat(now);
        Ok(())
    }

    /// Ends the session `id`, which its client closes. The leader then
    /// deletes its key, which deletes its ephemeral records.
    pub fn close_session(&mut self, id: i64) -> Result<(), SessionError> {
        let session = Rc::clone(self.get_session(id)?);
        self.remove_session(id);
        tracing::debug!(
            session_id = id,
            client_identity = %session.client_identity.escape_ascii(),
            "Session closing"
        );
        Ok(())
    }

    /// Takes the session `id` out of the live sessions and of the expiry
    /// queue, if it is live: the expiry task and the client that closes the
    /// session can both remove it.
    pub fn remove_session(&mut self, id: i64) {
        if let Some(session) = self.sessions.remove(&id) {
            self.unqueue(&session);
            self.metrics.active.dec();
        }
    }

    /// Stops the manager, when the term ends or the shard closes: it drops
    /// the sessions, which the leader of the next term restores from the
    /// database, and fails the calls that come after with
    /// [`SessionError::NodeIsNotLeader`].
    pub fn stop(&mut self) {
        self.stopped = true;
        self.metrics.active.sub(self.sessions.len() as i64);
        self.sessions.clear();
        self.queue.clear();
    }

    /// Starts, at `now`, the sessions that a new leader read with
    /// [`read_sessions`]. Returns the keys of the ephemeral records whose
    /// session is gone, which the leader deletes.
    ///
    /// [`read_sessions`]: super::read_sessions
    pub fn initialize(&mut self, stored: StoredSessions, now: Instant) -> Vec<Vec<u8>> {
        for (id, (timeout_ms, client_identity)) in stored.sessions {
            self.start_session(id, timeout_ms, &client_identity, now);
        }
        stored.orphaned_records
    }

    /// The live session `id`.
    fn get_session(&self, id: i64) -> Result<&Rc<Session>, SessionError> {
        if self.stopped {
            return Err(SessionError::NodeIsNotLeader);
        }
        self.sessions.get(&id).ok_or_else(|| {
            tracing::warn!(session_id = id, "Session not found");
            SessionError::SessionNotFound
        })
    }
}

#[cfg(test)]
#[path = "../../../test/controller/lead/session_manager/manager.rs"]
mod tests;

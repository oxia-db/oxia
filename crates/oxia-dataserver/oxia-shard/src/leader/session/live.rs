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

//! The live sessions of a leader, and the queue of their expiries. A session is a passive record:
//! it is queued by its deadline, and one task expires the sessions whose deadline has passed,
//! rather than a timer per session, as in Go.

use std::cell::Cell;
use std::collections::{BTreeSet, HashMap};
use std::rc::Rc;
use std::time::{Duration, Instant};

use oxia_db::StoredSessions;
use oxia_metrics::{Counter, KeyValue, Unit, UpDownCounter, new_counter, new_up_down_counter};

use super::session::Session;
use crate::Role;
use crate::error::ShardError;

/// The live sessions of the leader of a shard, for a term, as Go's
/// `sessionManager` has them: it keeps them alive, and queues them by their
/// deadline for the task that expires them. The [`Sessions`](super::Sessions) of
/// the term own it, and stop it when the term ends. It reads no clock: the times
/// are those that the caller passes.
#[derive(Debug)]
pub(super) struct LiveSessions {
    /// The live sessions, by id.
    pub(super) sessions: HashMap<i64, Rc<Session>>,
    /// The expiry queue: the live sessions that the expiry task didn't take
    /// out, by the deadline with which they were queued, their `queued_at`,
    /// then by id.
    pub(super) queue: BTreeSet<(Instant, i64)>,
    /// Whether the term ended, or the shard closed.
    pub(super) stopped: bool,
    pub(super) metrics: SessionMetrics,
}

/// What is recorded of the sessions, as Go's `sessionManager`.
#[derive(Debug)]
pub(super) struct SessionMetrics {
    pub(super) created: Counter,
    pub(super) closed: Counter,
    pub(super) expired: Counter,
    pub(super) active: UpDownCounter,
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

impl LiveSessions {
    /// No sessions yet, whose metrics have `labels`: those of the shard.
    #[must_use]
    pub(super) fn new(labels: &[KeyValue]) -> Self {
        LiveSessions {
            sessions: HashMap::new(),
            queue: BTreeSet::new(),
            stopped: false,
            metrics: SessionMetrics::new(labels),
        }
    }

    /// Starts the session `id`, whose timeout is `timeout_ms`, at `now`, and
    /// queues it for its expiry. A live session with the same id is replaced.
    ///
    /// Returns whether the deadline of the session is earlier than every
    /// queued one: the expiry task, which sleeps until the earliest, then has
    /// to look again. Once stopped, it starts no session, and returns
    /// `false`: the leader of the next term restores the sessions from the
    /// database.
    pub(super) fn start_session(
        &mut self,
        id: i64,
        timeout_ms: u32,
        client_identity: &[u8],
        now: Instant,
    ) -> bool {
        if self.stopped {
            return false;
        }
        let timeout = Duration::from_millis(u64::from(timeout_ms));
        let deadline = now + timeout;
        let session = Rc::new(Session {
            id,
            client_identity: client_identity.into(),
            timeout,
            deadline: Cell::new(deadline),
            queued_at: Cell::new(Some(deadline)),
        });
        match self.sessions.insert(id, session) {
            Some(replaced) => self.unqueue(&replaced),
            None => self.metrics.active.inc(),
        }
        // An equal deadline doesn't wake the task, as in Go, where it doesn't
        // move the new session to the top of the heap
        let earliest = self
            .queue
            .first()
            .is_none_or(|&(first, _)| deadline < first);
        self.queue.insert((deadline, id));
        tracing::debug!(
            session_id = id,
            client_identity = %client_identity.escape_ascii(),
            session_timeout = ?timeout,
            "Session started"
        );
        earliest
    }

    /// Keeps the session `id` alive, at `now`: its deadline moves to `now`
    /// plus its timeout. Allocates nothing.
    pub(super) fn keep_alive(&self, id: i64, now: Instant) -> Result<(), ShardError> {
        self.get_session(id)?.heartbeat(now);
        Ok(())
    }

    /// Ends the session `id`, which its client closes. The leader then
    /// deletes its key, which deletes its ephemeral records.
    pub(super) fn close_session(&mut self, id: i64) -> Result<(), ShardError> {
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
    pub(super) fn remove_session(&mut self, id: i64) {
        if let Some(session) = self.sessions.remove(&id) {
            self.unqueue(&session);
            self.metrics.active.dec();
        }
    }

    /// Stops, when the term ends or the shard closes: it drops
    /// the sessions, which the leader of the next term restores from the
    /// database, and fails the calls that come after with
    /// [`ShardError::NotLeader`], as Go's `ErrNodeIsNotLeader`: the clients try again on the
    /// leader of the shard.
    pub(super) fn stop(&mut self) {
        self.stopped = true;
        self.metrics.active.sub(self.sessions.len() as i64);
        self.sessions.clear();
        self.queue.clear();
    }

    /// Starts, at `now`, the sessions that the database of a new leader
    /// [holds](oxia_db::DatabaseReader::sessions). Returns the keys of the ephemeral
    /// records whose session is gone, which the leader deletes.
    pub(super) fn initialize(&mut self, stored: StoredSessions, now: Instant) -> Vec<Vec<u8>> {
        for (id, session) in stored.sessions {
            self.start_session(id, session.timeout_ms, &session.client_identity, now);
        }
        stored.orphaned_records
    }

    /// The live session `id`.
    fn get_session(&self, id: i64) -> Result<&Rc<Session>, ShardError> {
        if self.stopped {
            return Err(ShardError::NotLeader { role: Role::Leader });
        }
        self.sessions.get(&id).ok_or_else(|| {
            tracing::warn!(session_id = id, "Session not found");
            ShardError::SessionNotFound
        })
    }

    /// Takes out of the expiry queue the sessions whose deadline has passed
    /// at `now`, in the order of their deadlines. A session whose queued
    /// deadline has passed, but that got a keep-alive since it was queued, is
    /// queued again at its deadline.
    ///
    /// Returns the due sessions, which stay live until the expiry task deletes
    /// them, and the earliest deadline still queued, which the task sleeps
    /// until, if any.
    pub(super) fn collect_due_sessions(
        &mut self,
        now: Instant,
    ) -> (Vec<Rc<Session>>, Option<Instant>) {
        let mut due = Vec::new();
        while let Some(&(queued_at, id)) = self.queue.first() {
            if queued_at > now {
                return (due, Some(queued_at));
            }
            self.queue.pop_first();
            // A session is queued only while it is live
            let session = &self.sessions[&id];
            let deadline = session.deadline.get();
            if deadline > now {
                session.queued_at.set(Some(deadline));
                self.queue.insert((deadline, id));
            } else {
                session.queued_at.set(None);
                due.push(Rc::clone(session));
            }
        }
        (due, None)
    }

    /// Gives the due sessions of `batch` a last chance, right before the
    /// expiry task deletes them: a session that got a keep-alive since it was
    /// taken out of the queue, at `now`, is queued again if it is still live.
    ///
    /// Returns the others, which are expired. A session closed since it was
    /// taken out is among them if its deadline has passed, as in Go: its key is
    /// deleted again.
    pub(super) fn requeue_refreshed(
        &mut self,
        batch: &[Rc<Session>],
        now: Instant,
    ) -> Vec<Rc<Session>> {
        let mut expired = Vec::with_capacity(batch.len());
        for session in batch {
            let deadline = session.deadline.get();
            if deadline <= now {
                expired.push(Rc::clone(session));
            } else if self
                .sessions
                .get(&session.id)
                .is_some_and(|live| Rc::ptr_eq(live, session))
            {
                session.queued_at.set(Some(deadline));
                self.queue.insert((deadline, session.id));
            }
        }
        expired
    }

    /// Takes `session` out of the expiry queue, if it is in it.
    pub(super) fn unqueue(&mut self, session: &Session) {
        if let Some(queued_at) = session.queued_at.take() {
            self.queue.remove(&(queued_at, session.id));
        }
    }
}

#[cfg(test)]
#[path = "../../test/leader/session/live.rs"]
mod tests;

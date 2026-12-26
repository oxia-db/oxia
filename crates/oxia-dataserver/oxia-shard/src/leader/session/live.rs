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
//! it is queued by its deadline, and one loop expires the sessions whose deadline has passed,
//! rather than a timer per session, as in Go.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;
use std::time::{Duration, Instant};

use oxia_db::StoredSession;
use oxia_metrics::{Counter, KeyValue, Unit, UpDownCounter, new_counter, new_up_down_counter};

use super::session::Session;
use crate::error::ShardError;

/// The live sessions of the leader of a shard, for a term, as Go's
/// `sessionManager` has them, with their queue, by deadline. The loop of the
/// [`Sessions`](super::Sessions) owns them, and alone changes which they are. The
/// keep-alives have a [reader](Self::reader). It reads no clock: the times are
/// those that the caller passes.
///
/// They are dropped as the term ends: the leader of the next one restores them from
/// the database.
#[derive(Debug)]
pub(super) struct LiveSessions {
    /// The live sessions, by id, which the reader has too.
    sessions: Rc<RefCell<SessionsById>>,
    /// The expiry queue: the live sessions that the expiry didn't take out, by
    /// the deadline with which they were queued, their `queued_at`, then by id.
    queue: BTreeSet<(Instant, i64)>,
    pub(super) metrics: SessionMetrics,
}

type SessionsById = HashMap<i64, Rc<Session>>;

/// A reader of the [`LiveSessions`] of a leader, for the keep-alives: they move the
/// deadline of a session, and leave to the loop whether it is live.
#[derive(Debug)]
pub(super) struct LiveSessionsReader(Rc<RefCell<SessionsById>>);

impl LiveSessionsReader {
    /// Keeps the session `id` alive, at `now`: its deadline moves to `now`
    /// plus its timeout. Allocates nothing.
    pub(super) fn keep_alive(&self, id: i64, now: Instant) -> Result<(), ShardError> {
        find(&self.0.borrow(), id)?.heartbeat(now);
        Ok(())
    }
}

/// The session `id`, if it is live.
fn find(sessions: &SessionsById, id: i64) -> Result<&Rc<Session>, ShardError> {
    sessions.get(&id).ok_or_else(|| {
        tracing::warn!(session_id = id, "Session not found");
        ShardError::SessionNotFound
    })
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
            sessions: Rc::default(),
            queue: BTreeSet::new(),
            metrics: SessionMetrics::new(labels),
        }
    }

    /// Their reader, which follows them.
    pub(super) fn reader(&self) -> LiveSessionsReader {
        LiveSessionsReader(Rc::clone(&self.sessions))
    }

    /// Starts, at `now`, the sessions `stored` in the database of a new leader.
    pub(super) fn initialize(&mut self, stored: BTreeMap<i64, StoredSession>, now: Instant) {
        for (id, session) in stored {
            self.start_session(id, session.timeout_ms, &session.client_identity, now);
        }
    }

    /// Starts the session `id`, whose timeout is `timeout_ms`, at `now`, and
    /// queues it for its expiry. A live session with the same id is replaced.
    pub(super) fn start_session(
        &mut self,
        id: i64,
        timeout_ms: u32,
        client_identity: &[u8],
        now: Instant,
    ) {
        let timeout = Duration::from_millis(u64::from(timeout_ms));
        let deadline = now + timeout;
        let session = Rc::new(Session {
            id,
            client_identity: client_identity.into(),
            timeout,
            deadline: Cell::new(deadline),
            queued_at: Cell::new(Some(deadline)),
        });
        let replaced = self.sessions.borrow_mut().insert(id, session);
        match replaced {
            Some(replaced) => self.unqueue(&replaced),
            None => self.metrics.active.inc(),
        }
        self.queue.insert((deadline, id));
        tracing::debug!(
            session_id = id,
            client_identity = %client_identity.escape_ascii(),
            session_timeout = ?timeout,
            "Session started"
        );
    }

    /// Ends the session `id`, which its client closes. The leader then
    /// deletes its key, which deletes its ephemeral records.
    pub(super) fn close_session(&mut self, id: i64) -> Result<(), ShardError> {
        let session = Rc::clone(find(&self.sessions.borrow(), id)?);
        self.remove_session(id);
        tracing::debug!(
            session_id = id,
            client_identity = %session.client_identity.escape_ascii(),
            "Session closing"
        );
        Ok(())
    }

    /// Takes the session `id` out of the live sessions and of the expiry
    /// queue, if it is live: its expiry and the client that closes it can both
    /// remove it.
    pub(super) fn remove_session(&mut self, id: i64) {
        let removed = self.sessions.borrow_mut().remove(&id);
        if let Some(session) = removed {
            self.unqueue(&session);
            self.metrics.active.dec();
        }
    }

    /// The earliest deadline of the expiry queue, if a session is in it. The loop
    /// sleeps until then: a session that got a keep-alive since it was queued is
    /// queued again once it comes.
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.queue.first().map(|&(queued_at, _)| queued_at)
    }

    /// Takes out of the expiry queue the sessions whose deadline has passed
    /// at `now`, in the order of their deadlines. A session whose queued
    /// deadline has passed, but that got a keep-alive since it was queued, is
    /// queued again at its deadline.
    ///
    /// Returns the due sessions, which stay live until the loop has deleted
    /// them.
    pub(super) fn collect_due_sessions(&mut self, now: Instant) -> Vec<Rc<Session>> {
        let sessions = self.sessions.borrow();
        let mut due = Vec::new();
        while let Some(&(queued_at, id)) = self.queue.first()
            && queued_at <= now
        {
            self.queue.pop_first();
            // A session is queued only while it is live
            let session = &sessions[&id];
            let deadline = session.deadline.get();
            if deadline > now {
                session.queued_at.set(Some(deadline));
                self.queue.insert((deadline, id));
            } else {
                session.queued_at.set(None);
                due.push(Rc::clone(session));
            }
        }
        due
    }

    /// Gives the due sessions of `batch` a last chance, right before the
    /// loop deletes them, at `now`: a session that got a keep-alive since it was
    /// taken out of the queue is queued again if it is still live.
    ///
    /// Returns the others, which are expired. A session closed since it was
    /// taken out is among them if its deadline has passed, as in Go: its key is
    /// deleted again.
    pub(super) fn requeue_refreshed(
        &mut self,
        batch: &[Rc<Session>],
        now: Instant,
    ) -> Vec<Rc<Session>> {
        let sessions = self.sessions.borrow();
        let mut expired = Vec::with_capacity(batch.len());
        for session in batch {
            let deadline = session.deadline.get();
            if deadline <= now {
                expired.push(Rc::clone(session));
            } else if sessions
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
    fn unqueue(&mut self, session: &Session) {
        if let Some(queued_at) = session.queued_at.take() {
            self.queue.remove(&(queued_at, session.id));
        }
    }
}

impl Drop for LiveSessions {
    fn drop(&mut self) {
        // A reader can outlive them: a call holds one until it is answered
        let sessions = self.sessions.take();
        self.metrics.active.sub(sessions.len() as i64);
    }
}

#[cfg(test)]
#[path = "../../test/leader/session/live.rs"]
mod tests;

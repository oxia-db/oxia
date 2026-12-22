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

//! A live session of a leader, and the queue of the expiries of the sessions,
//! as `session.go` is in Go. A session is a passive record: the manager queues
//! it by its deadline, and one task expires the sessions whose deadline has
//! passed, rather than a timer per session.
//!
//! That task, Go's `expiryLoop` and `expireSessions`, sleeps until the earliest
//! deadline, or until [`SessionManager::start_session`] queues an earlier one,
//! takes the due sessions with [`SessionManager::collect_due_sessions`], and
//! deletes them through the leader in batches of 128, each checked with
//! [`SessionManager::requeue_refreshed`] right before its deletion.

use std::cell::Cell;
use std::rc::{Rc, Weak};
use std::time::Duration;

use oxia_rt::Instant;
use roble::Fs;

use super::leader_controller::LeaderController;
use super::session_manager::{SessionManager, Sessions};
use crate::rpc::rpc_provider::ReplicationRpc;

/// The sessions that the expiry task deletes in one write, as Go's
/// `expiryBatchSize`.
const EXPIRY_BATCH_SIZE: usize = 128;

/// How long the expiry task sleeps with no session queued, as Go's
/// `idleExpiryWait`.
const IDLE_EXPIRY_WAIT: Duration = Duration::from_secs(60 * 60);

/// A live session of the leader of a shard.
///
/// Shared, in an `Rc`. The [`SessionManager`] owns it: it keeps it in its map
/// and its expiry queue, and only it changes its deadlines. The due sessions
/// that [`SessionManager::collect_due_sessions`] returns borrow it while the
/// expiry task deletes their keys, until the task hands them back to
/// [`SessionManager::requeue_refreshed`]. No lock: the tasks of the leader run
/// one at a time, on the core of its shard.
#[derive(Debug)]
pub struct Session {
    /// The id of the session: the offset of the entry that created it.
    pub(super) id: i64,
    /// The identity of the client that created it.
    pub(super) client_identity: Box<[u8]>,
    pub(super) timeout: Duration,
    /// When the session expires: a keep-alive moves it to its own time plus
    /// the timeout.
    pub(super) deadline: Cell<Instant>,
    /// The deadline with which the session is in the expiry queue, or `None`
    /// once the expiry task took it out. It lags behind `deadline`, since a
    /// keep-alive leaves the queue as it is: the session is queued again at
    /// its deadline when the queued one comes.
    pub(super) queued_at: Cell<Option<Instant>>,
}

impl Session {
    /// Moves the deadline of the session to `now` plus its timeout.
    pub(super) fn heartbeat(&self, now: Instant) {
        self.deadline.set(now + self.timeout);
    }
}

impl SessionManager {
    /// Starts the session `id`, whose timeout is `timeout_ms`, at `now`, and
    /// queues it for its expiry. A live session with the same id is replaced.
    ///
    /// Returns whether the deadline of the session is earlier than every
    /// queued one: the expiry task, which sleeps until the earliest, then has
    /// to look again. A stopped manager starts no session, and returns
    /// `false`: the leader of the next term restores the sessions from the
    /// database.
    pub fn start_session(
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

    /// Takes out of the expiry queue the sessions whose deadline has passed
    /// at `now`, in the order of their deadlines. A session whose queued
    /// deadline has passed, but that got a keep-alive since it was queued, is
    /// queued again at its deadline.
    ///
    /// Returns the due sessions, which stay live until the expiry task deletes
    /// them, and the earliest deadline still queued, which the task sleeps
    /// until, if any.
    pub fn collect_due_sessions(&mut self, now: Instant) -> (Vec<Rc<Session>>, Option<Instant>) {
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
    pub fn requeue_refreshed(&mut self, batch: &[Rc<Session>], now: Instant) -> Vec<Rc<Session>> {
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

impl Sessions {
    /// The expiry task, as Go's `expiryLoop`: it expires the sessions whose
    /// deadline has passed, and ends once the manager is stopped, or the
    /// leader is gone.
    pub(super) async fn expiry_loop<F: Fs + 'static, R: ReplicationRpc + 'static>(
        self: Rc<Self>,
        leader: Weak<LeaderController<F, R>>,
    ) {
        loop {
            let (due, next) = {
                let mut manager = self.manager.borrow_mut();
                if manager.stopped {
                    return;
                }
                manager.collect_due_sessions(self.runtime.now())
            };
            if !due.is_empty() {
                self.expire_sessions(&leader, &due).await;
                continue;
            }
            let wait = next.map_or(IDLE_EXPIRY_WAIT, |next| next - self.runtime.now());
            let _ = self.runtime.timeout(wait, self.wake.notified()).await;
        }
    }

    /// Deletes the keys of the `due` sessions, as Go's `expireSessions`, in
    /// batches, and removes them from the manager.
    pub(super) async fn expire_sessions<F: Fs + 'static, R: ReplicationRpc + 'static>(
        &self,
        leader: &Weak<LeaderController<F, R>>,
        due: &[Rc<Session>],
    ) {
        for batch in due.chunks(EXPIRY_BATCH_SIZE) {
            if self.is_stopped() {
                return;
            }
            let expired = self
                .manager
                .borrow_mut()
                .requeue_refreshed(batch, self.runtime.now());
            if expired.is_empty() {
                continue;
            }
            let Some(leader) = leader.upgrade() else {
                return;
            };
            let ids: Vec<_> = expired.iter().map(|session| session.id).collect();
            for session in &expired {
                tracing::warn!(
                    session_id = session.id,
                    client_identity = %session.client_identity.escape_ascii(),
                    "Session expired"
                );
            }
            if let Err(error) = self.delete_sessions(&leader, &ids).await {
                tracing::error!(%error, count = ids.len(), "Failed to delete expired sessions");
            }
            let mut manager = self.manager.borrow_mut();
            for id in ids {
                manager.remove_session(id);
                manager.metrics.expired.inc();
            }
        }
    }
}

#[cfg(test)]
#[path = "../../test/controller/lead/session.rs"]
mod tests;

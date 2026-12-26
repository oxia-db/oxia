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

//! A live session of a leader, and the bounds of its timeout.

use std::cell::Cell;
use std::time::{Duration, Instant};

use crate::error::ShardError;

/// The longest timeout of a session.
const MAX_SESSION_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// The shortest timeout of a session.
pub(crate) const MIN_SESSION_TIMEOUT: Duration = Duration::from_secs(2);

/// A live session of the leader of a shard.
///
/// Shared, in an `Rc`. [`LiveSessions`] owns it, in its map and its expiry
/// queue. A keep-alive borrows it, through their [reader], to move its
/// deadline. The loop of the sessions holds those that are due, from
/// [`LiveSessions::collect_due_sessions`] until it hands them back to
/// [`LiveSessions::requeue_refreshed`]. No lock: the tasks of the leader run
/// one at a time, on the data slot of its shard.
///
/// [`LiveSessions`]: super::live::LiveSessions
/// [reader]: super::live::LiveSessionsReader
/// [`LiveSessions::collect_due_sessions`]: super::live::LiveSessions::collect_due_sessions
/// [`LiveSessions::requeue_refreshed`]: super::live::LiveSessions::requeue_refreshed
#[derive(Debug)]
pub(super) struct Session {
    /// The id of the session: the offset of the entry that created it.
    pub(super) id: i64,
    /// The identity of the client that created it.
    pub(super) client_identity: Box<[u8]>,
    pub(super) timeout: Duration,
    /// When the session expires: a keep-alive moves it to its own time plus
    /// the timeout.
    pub(super) deadline: Cell<Instant>,
    /// The deadline with which the session is in the expiry queue, or `None`
    /// once the loop took it out. It lags behind `deadline`, since a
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

/// Checks the timeout of a new session, `timeout_ms`, against the bounds of
/// the timeouts, as Go's `createSession` does.
pub(super) fn validate_session_timeout(timeout_ms: u32) -> Result<(), ShardError> {
    let timeout = Duration::from_millis(u64::from(timeout_ms));
    if timeout > MAX_SESSION_TIMEOUT || timeout < MIN_SESSION_TIMEOUT {
        return Err(ShardError::InvalidSessionTimeout { timeout_ms });
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../test/leader/session/session.rs"]
mod tests;

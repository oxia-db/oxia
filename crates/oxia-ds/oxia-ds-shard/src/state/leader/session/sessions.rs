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

//! The sessions of a term, and the calls of their clients.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

use oxia_async::{CancellationToken, Tasks, promise};
use oxia_ds_db::StoredSession;
use oxia_metrics::labels_for_shard;
use roble::Fs;
use tokio::sync::Notify;

use super::expiry;
use super::live::LiveSessions;
use super::records::Records;
use super::session::{MAX_SESSION_TIMEOUT, MIN_SESSION_TIMEOUT};
use crate::Role;
use crate::error::ShardError;
use crate::shard::ShardContext;
use crate::state::leader::quorum::ProposalWriter;
use crate::transport::ReplicationProvider;

/// The sessions of a term, as Go's `sessionManager` is to its leader.
///
/// The leader starts them, and closes them as its term ends. The calls of the clients hold them
/// until they are answered.
pub(crate) struct Sessions {
    state: Rc<State>,
    /// The expiry, and the creations and the closes in flight, in the context of the term.
    tasks: Tasks,
}

/// What the calls and the [expiry] change, on the thread of the shard. It can change at each
/// `await`: none has the live sessions borrowed across one.
pub(super) struct State {
    pub(super) live: RefCell<LiveSessions>,
    pub(super) records: Records,
    /// Tells the expiry that a session started.
    pub(super) started: Notify,
}

impl Sessions {
    /// The sessions of the term that `quorum` leads, in the context `ctx`: those that are
    /// `stored` in the database of `shard` are live again, from now on.
    pub(crate) fn new<F, R, W>(
        ctx: CancellationToken,
        shard: &Rc<ShardContext<F, R>>,
        quorum: Rc<W>,
        stored: BTreeMap<i64, StoredSession>,
    ) -> Self
    where
        F: Fs + 'static,
        R: ReplicationProvider + 'static,
        W: ProposalWriter + 'static,
    {
        let mut live = LiveSessions::new(&labels_for_shard(&shard.namespace, shard.id));
        live.initialize(stored, Instant::now());
        let state = Rc::new(State {
            live: RefCell::new(live),
            records: Records::new(shard.id, quorum),
            started: Notify::new(),
        });
        let tasks = Tasks::new(ctx);
        tasks.spawn(expiry::expire_sessions(
            tasks.ctx().clone(),
            Rc::clone(&state),
        ));
        Sessions { state, tasks }
    }

    /// Creates a session of the client `identity`, as Go's `CreateSession`, and returns its
    /// id: its key, which holds its metadata, is written in the entry whose offset is its
    /// id, and it expires unless it gets a keep-alive within `timeout_ms`.
    ///
    /// # Errors
    ///
    /// - [`ShardError::SessionTimeoutInvalid`]: the timeout is out of bounds.
    /// - [`ShardError::NotLeader`]: the term has ended.
    /// - Those of the [write](ProposalWriter::write) of the quorum, and of the apply of the write.
    pub(crate) async fn create_session(
        &self,
        timeout_ms: u32,
        identity: &[u8],
    ) -> Result<i64, ShardError> {
        let timeout = Duration::from_millis(u64::from(timeout_ms));
        if !(MIN_SESSION_TIMEOUT..=MAX_SESSION_TIMEOUT).contains(&timeout) {
            return Err(ShardError::SessionTimeoutInvalid { timeout_ms });
        }
        self.check_leading()?;
        let state = Rc::clone(&self.state);
        let identity: Box<[u8]> = identity.into();
        self.finish(async move {
            let id = state.records.create(timeout_ms, &identity).await?;
            let mut live = state.live.borrow_mut();
            // Its timeout runs from here: the time that the write took isn't the client's
            live.start_session(id, timeout_ms, &identity, Instant::now());
            live.metrics.created.inc();
            state.started.notify_one();
            Ok(id)
        })
        .await
    }

    /// Keeps the session `session_id` alive, as Go's `KeepAlive`. It allocates nothing.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the term has ended.
    /// - [`ShardError::SessionNotFound`]: the session isn't live.
    pub(crate) fn keep_alive(&self, session_id: i64) -> Result<(), ShardError> {
        self.check_leading()?;
        let live = self.state.live.borrow();
        live.keep_alive(session_id, Instant::now())
    }

    /// Closes the session `session_id`, as Go's `CloseSession`: its key is deleted, which
    /// deletes its ephemeral records. It isn't live from the start, whatever becomes of the write.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the term has ended.
    /// - [`ShardError::SessionNotFound`]: the session isn't live.
    /// - Those of the [write](ProposalWriter::write) of the quorum, and of the apply of the write.
    pub(crate) async fn close_session(&self, session_id: i64) -> Result<(), ShardError> {
        self.check_leading()?;
        self.state.live.borrow_mut().close_session(session_id)?;
        let state = Rc::clone(&self.state);
        self.finish(async move {
            state.records.delete(&[session_id]).await?;
            state.live.borrow().metrics.closed.inc();
            Ok(())
        })
        .await
    }

    /// Does `work` in a task of the sessions, and waits for its answer. A caller that goes away
    /// meanwhile doesn't cut it: a session whose record is written is live, or closed.
    async fn finish<T: 'static>(
        &self,
        work: impl Future<Output = Result<T, ShardError>> + 'static,
    ) -> Result<T, ShardError> {
        let (client, answered) = promise();
        self.tasks.spawn(async move { client.resolve(work.await) });
        let role = Role::Leader;
        answered
            .await
            .unwrap_or(Err(ShardError::NotLeader { role }))
    }

    /// Checks that the term hasn't ended.
    fn check_leading(&self) -> Result<(), ShardError> {
        if self.tasks.is_closing() {
            return Err(ShardError::NotLeader { role: Role::Leader });
        }
        Ok(())
    }

    /// Ends the sessions with their term, as Go's `stop`: the calls from now on hear that it has
    /// ended. It waits for the answers of the writes that are in flight, so the quorum and the
    /// worker that applies, which give them, end first.
    pub(crate) async fn close(&self) {
        self.tasks.close().await;
        // A call can hold the sessions for a while more
        self.state.live.borrow_mut().clear();
    }
}

#[cfg(test)]
#[path = "../../../test/state/leader/session/sessions.rs"]
mod tests;

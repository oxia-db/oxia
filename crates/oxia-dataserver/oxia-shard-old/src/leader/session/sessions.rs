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

//! The handle on the sessions of a term.

use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Instant;

use oxia_async::{CancellationToken, promise};
use oxia_db::StoredSession;
use oxia_metrics::labels_for_shard;
use roble::Fs;
use tokio::sync::mpsc;

use super::actor::{Actor, Answer, Call, Creation};
use super::live::{LiveSessions, LiveSessionsReader};
use super::session::validate_session_timeout;
use crate::error::ShardError;
use crate::leader::quorum::Proposal;
use crate::shard::{Committed, ShardEnv};
use crate::tasks::Tasks;
use crate::{Role, ShardWriter};

/// The sessions of a term, as Go's `sessionManager` is to its leader: the handle on their
/// [actor](super::actor), which has the live ones, and has the quorum of the term write what
/// changes them.
///
/// The leader starts them, and closes them as its term ends. The calls of the clients hold them
/// until they are answered.
#[derive(Debug)]
pub(crate) struct Sessions {
    calls: mpsc::UnboundedSender<Call>,
    live: LiveSessionsReader,
    /// The actor, in the context of the term.
    tasks: Tasks,
}

impl Sessions {
    /// Starts the sessions of the term that `quorum` leads, in the context `ctx`: those that are
    /// `stored` in the database of the shard of `env` are live again, from now on.
    pub(crate) fn start<F: Fs, R, W>(
        ctx: CancellationToken,
        env: &ShardEnv<F, R>,
        quorum: Rc<W>,
        stored: BTreeMap<i64, StoredSession>,
    ) -> Self
    where
        W: ShardWriter<Request = Proposal, Response = Committed> + 'static,
    {
        let (sessions, actor) = Self::new(ctx, env, quorum, stored);
        sessions.tasks.spawn(actor.run());
        sessions
    }

    /// The sessions of [`start`](Self::start), and their actor, which doesn't run yet.
    pub(super) fn new<F: Fs, R, W>(
        ctx: CancellationToken,
        env: &ShardEnv<F, R>,
        quorum: Rc<W>,
        stored: BTreeMap<i64, StoredSession>,
    ) -> (Self, Actor<W>)
    where
        W: ShardWriter<Request = Proposal, Response = Committed>,
    {
        let mut live = LiveSessions::new(&labels_for_shard(&env.namespace, env.shard));
        live.initialize(stored, Instant::now());
        let tasks = Tasks::new(env.config.runtime.clone(), ctx);
        let (calls, to_take) = mpsc::unbounded_channel();
        let sessions = Sessions {
            calls,
            live: live.reader(),
            tasks,
        };
        let ctx = sessions.tasks.ctx().clone();
        let actor = Actor::new(env.shard, quorum, ctx, to_take, live);
        (sessions, actor)
    }

    /// Creates a session of the client `identity`, as Go's `CreateSession`, and returns its
    /// id: its key, which holds its metadata, is written in the entry whose offset is its
    /// id, and it expires unless it gets a keep-alive within `timeout_ms`.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidSessionTimeout`]: the timeout is out of bounds.
    /// - Those of the [write](ShardWriter::write) of the quorum, and of the apply of the write.
    pub(crate) async fn create_session(
        &self,
        timeout_ms: u32,
        identity: &[u8],
    ) -> Result<i64, ShardError> {
        validate_session_timeout(timeout_ms)?;
        self.call(|client| {
            Call::Create(Creation {
                timeout_ms,
                identity: identity.into(),
                client,
            })
        })
        .await
    }

    /// Keeps the session `session_id` alive, as Go's `KeepAlive`. It doesn't go through the actor,
    /// and allocates nothing.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the term has ended.
    /// - [`ShardError::SessionNotFound`]: the session isn't live.
    pub(crate) fn keep_alive(&self, session_id: i64) -> Result<(), ShardError> {
        if self.tasks.ctx().is_cancelled() {
            return Err(ShardError::NotLeader { role: Role::Leader });
        }
        self.live.keep_alive(session_id, Instant::now())
    }

    /// Closes the session `session_id`, as Go's `CloseSession`: its key is deleted, which
    /// deletes its ephemeral records.
    ///
    /// # Errors
    ///
    /// - [`ShardError::SessionNotFound`]: the session isn't live.
    /// - Those of the [write](ShardWriter::write) of the quorum, and of the apply of the write.
    pub(crate) async fn close_session(&self, session_id: i64) -> Result<(), ShardError> {
        self.call(|client| Call::Close { session_id, client }).await
    }

    /// Has the actor take the call that `call` makes, with what gives its answer, which this waits
    /// for. A caller that goes away meanwhile doesn't take the call back.
    async fn call<T>(&self, call: impl FnOnce(Answer<T>) -> Call) -> Result<T, ShardError> {
        let (client, answered) = promise();
        // An actor that has ended, or that ends, drops the call, and its answer with it
        let _ = self.calls.send(call(client));
        let role = Role::Leader;
        answered
            .await
            .unwrap_or(Err(ShardError::NotLeader { role }))
    }

    /// Ends the sessions with their term, as Go's `stop`: the calls from now on hear that it has
    /// ended. It waits for the answers of the writes that are in flight, so the quorum and the
    /// replica of the leader, which give them, end first.
    pub(crate) async fn close(&self) {
        self.tasks.close().await;
    }
}

#[cfg(test)]
#[path = "../../test/leader/session/sessions.rs"]
mod tests;

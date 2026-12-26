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

//! The handle on a shard, and how it starts, closes and goes.

use std::cell::Cell;
use std::fmt;
use std::rc::Rc;

use oxia_async::{CancellationToken, Promise, Tasks, promise};
use oxia_key::compare::Encoder;
use roble::Fs;
use tokio::sync::mpsc;

use super::actor::Actor;
use super::call::{Answer, Call, Change};
use super::{Published, ShardState};
use crate::error::ShardError;
use crate::metrics::DirectorMetrics;
use crate::rpc::ReplicationRpc;
use crate::{DirectorConfig, Role};

/// A shard of a data slot on this member, as Go's leader and follower controllers: a handle on
/// its actor, the task that alone changes it.
///
/// The calls of the coordinator and of the leaders of other servers open it, as Go's
/// `GetOrCreateLeader` and `GetOrCreateFollower` do, and move it from one role to the next, one
/// at a time, in the order in which they come. A call goes on to its end even if its caller goes
/// away, but for [`become_leader`](Self::become_leader). A later [term](Self::new_term) goes ahead
/// of the calls that wait. The one under way ends early for it, if it waits for another server, and
/// so it does for the [deletion](Self::delete) of the shard, and for the next
/// [snapshot](Self::install_snapshot) of the same leader.
///
/// The calls of the clients don't wait for those: they go to the leader, or hear at once that
/// there is none. Nor does [`get_status`](Self::get_status).
///
/// Once it is [closed](Self::close), or [deleted](Self::delete), or once the server closes, it
/// refuses every call, with [`ShardError::Closed`]. It closes as its last handle is dropped too.
pub struct ShardHandle<F: Fs + 'static, R: ReplicationRpc + 'static> {
    id: i64,
    /// The calls to the actor, which takes them in their order.
    calls: mpsc::UnboundedSender<Call<F, R>>,
    /// What the calls that don't wait for the actor take.
    pub(super) published: Rc<Published<F, R>>,
    /// The task of the actor, in the context of the shard: once it is cancelled, the shard is
    /// closed, or closes.
    actor: Tasks,
    /// How the files closed, for the first who waits for it.
    closed: Cell<Option<Promise<Result<(), ShardError>>>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Drop for ShardHandle<F, R> {
    /// No client is left to serve. What the leader published has a handle on the database, and on
    /// the quorum, whose environment has a handle on it: nothing else would free them if the actor
    /// goes before it closes the shard, as when its server fails to start.
    fn drop(&mut self) {
        self.published.close();
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> fmt::Debug for ShardHandle<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardHandle")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardHandle<F, R> {
    /// The shard `id` of the director of `config` and `metrics`, which no call opened yet.
    /// `ctx` is its context.
    pub(crate) fn new(
        id: i64,
        config: Rc<DirectorConfig<F, R>>,
        metrics: Rc<DirectorMetrics>,
        ctx: CancellationToken,
    ) -> Self {
        let (calls, to_take) = mpsc::unbounded_channel();
        let published = Rc::default();
        let tasks = Tasks::new(config.runtime.clone(), ctx.clone());
        let actor = Actor::new(id, config, metrics, Rc::clone(&published), ctx, to_take);
        let (resolver, closed) = promise();
        tasks.spawn(async move { resolver.resolve(actor.run().await) });
        ShardHandle {
            id,
            calls,
            published,
            actor: tasks,
            closed: Cell::new(Some(closed)),
        }
    }

    /// The id of the shard.
    #[must_use]
    pub fn id(&self) -> i64 {
        self.id
    }

    /// Opens the shard, if no call did yet, and returns its term, or -1 without one.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`], and those of the database and of the log.
    pub async fn open(
        &self,
        namespace: &str,
        key_sorting: Option<Encoder>,
    ) -> Result<i64, ShardError> {
        self.change(|answer| Change::Open {
            namespace: namespace.to_owned(),
            key_sorting,
            answer,
        })
        .await
    }

    /// Has the actor make the change that `change` makes with what gives its answer, which this
    /// returns.
    pub(super) async fn change<T>(
        &self,
        change: impl FnOnce(Answer<T>) -> Change,
    ) -> Result<T, ShardError> {
        let (answer, answered) = promise();
        self.answer_to(Call::Change(Box::new(change(answer))), answered)
            .await
    }

    /// What `look` finds in the shard, between two changes.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`], and [`ShardError::NotMember`]: no call opened the shard.
    pub(super) async fn look<T: 'static>(
        &self,
        look: impl FnOnce(&ShardState<F, R>) -> T + 'static,
    ) -> Result<T, ShardError> {
        let (answer, answered) = promise();
        let look = move |state: Option<&ShardState<F, R>>| {
            answer.resolve(state.map(look).ok_or(ShardError::NotMember));
        };
        self.answer_to(Call::Look(Box::new(look)), answered).await
    }

    /// Sends `call` to the actor, and waits for what it answers, which comes with `answered`.
    async fn answer_to<T>(
        &self,
        call: Call<F, R>,
        answered: Promise<Result<T, ShardError>>,
    ) -> Result<T, ShardError> {
        // An actor that has ended, or that ends, drops the call, and its answer with it
        let _ = self.calls.send(call);
        answered.await.unwrap_or(Err(ShardError::Closed))
    }

    /// Checks that the shard isn't closed, and doesn't close: another member may lead it since,
    /// and what this one has is then old.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`].
    pub(super) fn check_open(&self) -> Result<(), ShardError> {
        if self.actor.ctx().is_cancelled() {
            return Err(ShardError::Closed);
        }
        Ok(())
    }

    /// Checks that the shard has the role `role`, as the calls that don't wait for its changes
    /// see it.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed, or closes.
    /// - [`ShardError::NotLeader`]: `role` is the leader's, and the shard has another.
    /// - [`ShardError::InvalidStatus`]: `role` is another one, which the shard doesn't have.
    pub(crate) fn check_role(&self, role: Role) -> Result<(), ShardError> {
        let current = self.published.role();
        if role == current {
            return Ok(());
        }
        self.check_open()?;
        Err(match role {
            Role::Leader => ShardError::NotLeader { role: current },
            _ => ShardError::InvalidStatus { role: current },
        })
    }

    /// Closes the shard, as the server shuts down. Closing it again does nothing.
    ///
    /// # Errors
    ///
    /// Those of the log and of the database, which are logged too. Both close even if one of
    /// them fails to, and the shard is closed all the same.
    pub async fn close(&self) -> Result<(), ShardError> {
        self.actor.close().await;
        match self.closed.take() {
            Some(closed) => closed.await.unwrap_or(Ok(())),
            None => Ok(()),
        }
    }

    /// Deletes the shard in `term`, as Go's `DeleteShard`, with its log and its database. It
    /// doesn't wait for another server: a call that does ends. The caller then has the director
    /// [forget](crate::ShardDirector::remove) the shard.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the server shut down, or another call deleted the shard.
    /// - [`ShardError::InvalidTerm`]: the term is before the shard's.
    /// - Those of the log and of the database. What is left opens again for the next call.
    pub async fn delete(&self, namespace: &str, term: i64) -> Result<(), ShardError> {
        self.change(|answer| Change::Delete {
            namespace: namespace.to_owned(),
            term,
            answer,
        })
        .await
    }
}

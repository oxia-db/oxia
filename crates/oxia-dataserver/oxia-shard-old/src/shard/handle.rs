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

//! The handle on a shard, and its calls.

use std::cell::Cell;
use std::fmt;
use std::path::Path;
use std::rc::Rc;

use oxia_async::{CancellationToken, Promise, promise};
use oxia_db::{Checkpoint, DatabaseReader, DbReader, INVALID_TERM};
use oxia_key::compare::Encoder;
use roble::Fs;
use tokio::sync::mpsc;

use super::actor::Actor;
use super::call::{Answer, Call, Change};
use super::{Published, ShardEnv, ShardRole, ShardState};
use crate::error::ShardError;
use crate::metrics::DirectorMetrics;
use crate::rpc::{ReplicationRpc, Replies, Requests, Stream};
use crate::tasks::Tasks;
use crate::{
    DirectorConfig, FencedHead, Leadership, NewFollower, NewTermConfig, Role, Shard, ShardStatus,
    SplitRange,
};

/// A reader of the database of a shard, with the environment that names it.
type OpenDatabase<F, R> = (Rc<ShardEnv<F, R>>, DbReader<F>);

/// The [`Shard`] of a [`Director`](crate::Director): a handle on its actor, the task that alone
/// changes it. The shard closes as its last handle is dropped too.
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

    /// Has the actor make the change that `change` makes with what gives its answer, which this
    /// returns. It is for `call`, as the server names it, of `term`.
    async fn change<T>(
        &self,
        call: &'static str,
        term: i64,
        change: impl FnOnce(Answer<T>) -> Change,
    ) -> Result<T, ShardError> {
        let (answer, answered) = Answer::new(call, self.id, term);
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

    /// A reader of the database of the shard, with its environment. The shard waits for it to be
    /// dropped before it closes the database, or replaces it.
    async fn database(&self) -> Result<OpenDatabase<F, R>, ShardError> {
        self.look(|state| {
            let replica = state.replica();
            (Rc::clone(replica.env()), replica.reader().clone())
        })
        .await
    }
}

/// Those that move the shard from one role to the next, or that need its database in any role, are
/// messages to its actor. The others don't wait for it.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> Shard for ShardHandle<F, R> {
    fn id(&self) -> i64 {
        self.id
    }

    async fn new_term(
        &self,
        namespace: &str,
        term: i64,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        self.change("NewTerm", term, |answer| Change::NewTerm {
            namespace: namespace.to_owned(),
            term,
            config,
            answer,
        })
        .await
    }

    async fn become_leader(
        &self,
        namespace: &str,
        leadership: Leadership,
    ) -> Result<(), ShardError> {
        self.change("BecomeLeader", leadership.term, |answer| {
            Change::BecomeLeader {
                namespace: namespace.to_owned(),
                leadership,
                answer,
            }
        })
        .await
    }

    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError> {
        self.change("AddFollower", new_follower.term, |answer| {
            Change::AddFollower {
                new_follower,
                answer,
            }
        })
        .await
    }

    async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        self.change("RemoveObserver", term, |answer| Change::RemoveObserver {
            term,
            follower: follower.to_owned(),
            target_shard,
            answer,
        })
        .await
    }

    async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        self.change("FreezeShard", term, |answer| Change::Freeze {
            term,
            frozen,
            answer,
        })
        .await
    }

    /// As Go's follower, it doesn't wait for a change. A coordinator that takes over gives a member
    /// 3 s to say that it is in its place, and elects a leader otherwise, for which the shard would
    /// leave the install of a snapshot halfway.
    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        self.check_open()?;
        let mut status = self.published.status()?;
        if let Ok(replica) = self
            .published
            .ask_leader(|leader| Rc::clone(&leader.replica))
        {
            status.stats = Some(replica.stats().await);
        }
        Ok(status)
    }

    async fn delete(&self, namespace: &str, term: i64) -> Result<(), ShardError> {
        self.change("DeleteShard", term, |answer| Change::Delete {
            namespace: namespace.to_owned(),
            term,
            answer,
        })
        .await
    }

    async fn truncate(
        &self,
        namespace: &str,
        term: i64,
        head_offset: i64,
    ) -> Result<i64, ShardError> {
        self.change("Truncate", term, |answer| Change::Truncate {
            namespace: namespace.to_owned(),
            term,
            head_offset,
            answer,
        })
        .await
    }

    async fn append_entries(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let replicated = self.change("Replicate", term, |answer| Change::Replicate {
            namespace: namespace.to_owned(),
            term,
            split,
            stream: Stream { requests, replies },
            answer,
        });
        // The follower serves it, while the shard takes other calls
        let ended = replicated.await?;
        ended.await.unwrap_or(Err(ShardError::StreamEnded))
    }

    async fn install_snapshot(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        self.change("SendSnapshot", term, |answer| Change::InstallSnapshot {
            namespace: namespace.to_owned(),
            term,
            split,
            stream: Stream { requests, replies },
            answer,
        })
        .await
    }

    async fn create_session(&self, timeout_ms: u32, identity: &[u8]) -> Result<i64, ShardError> {
        let sessions = self.writable_sessions()?;
        sessions.create_session(timeout_ms, identity).await
    }

    async fn keep_alive(&self, session_id: i64) -> Result<(), ShardError> {
        self.sessions()?.keep_alive(session_id)
    }

    async fn close_session(&self, session_id: i64) -> Result<(), ShardError> {
        let sessions = self.writable_sessions()?;
        sessions.close_session(session_id).await
    }

    async fn while_leading<T>(
        &self,
        stream: impl Future<Output = T>,
    ) -> Result<Option<T>, ShardError> {
        let streams = self.ask_leader(|leader| leader.quorum.env().streams())?;
        Ok(streams.run_until_cancelled(stream).await)
    }

    async fn open(&self, namespace: &str, key_sorting: Option<Encoder>) -> Result<i64, ShardError> {
        self.change("Open", INVALID_TERM, |answer| Change::Open {
            namespace: namespace.to_owned(),
            key_sorting,
            answer,
        })
        .await
    }

    async fn commit_offset(&self) -> Result<i64, ShardError> {
        self.look(|state| state.replica().log().applied_offset())
            .await
    }

    async fn checkpoint(&self) -> Result<Checkpoint<F>, ShardError> {
        let (env, db) = self.database().await?;
        let (resolver, taken) = promise();
        // In a task of the shard, as a snapshot runs to its end, though its caller goes away
        self.actor.spawn(async move {
            let taken = db.snapshot().await;
            let generation = env.config.databases.generation(&env.namespace, env.shard);
            let taken = taken.map(|snapshot| Checkpoint {
                snapshot,
                generation,
            });
            if let Err(Ok(left)) = resolver.try_resolve(taken) {
                let _ = left.snapshot.close().await;
            }
        });
        let taken = taken.await.map_err(|_broken| ShardError::Closed)?;
        Ok(taken?)
    }

    async fn with_database<T>(
        &self,
        generation: u64,
        f: impl AsyncFnOnce(&Path) -> T,
    ) -> Result<T, ShardError> {
        let (env, db) = self.database().await?;
        let databases = &env.config.databases;
        if databases.generation(&env.namespace, env.shard) != generation {
            return Err(ShardError::DatabaseReplaced);
        }
        let used = f(&databases.dir(&env.namespace, env.shard)).await;
        drop(db);
        Ok(used)
    }

    async fn close(&self) -> Result<(), ShardError> {
        self.actor.close().await;
        match self.closed.take() {
            Some(closed) => closed.await.unwrap_or(Err(ShardError::Closed)),
            None => Ok(()),
        }
    }
}

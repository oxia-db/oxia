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

//! A shard: its lock, and how what is behind it opens, closes and goes.

use std::cell::Cell;
use std::fmt;
use std::rc::Rc;

use oxia_async::CancellationToken;
use oxia_key::compare::Encoder;
use roble::Fs;
use tokio::sync::RwLock;

use super::{Changed, Published, ShardEnv, ShardRole, ShardState};
use crate::error::ShardError;
use crate::leader::Leader;
use crate::metrics::DirectorMetrics;
use crate::replica::Replica;
use crate::rpc::ReplicationRpc;
use crate::{DirectorConfig, Role};

/// A shard of a data slot on this member, as Go's leader and follower controllers.
///
/// The calls of the coordinator and of the leaders of other servers open it, as Go's
/// `GetOrCreateLeader` and `GetOrCreateFollower` do, and move it from one role to the next,
/// one at a time. Each of them must run to its end: dropped halfway, it takes what the shard
/// has with it, until another one opens the shard. The calls of the clients go to the leader, or
/// hear at once that there is none: they don't wait for a change.
///
/// Once it is [closed](Self::close), or [deleted](Self::delete), or once the server closes, it
/// refuses every call, with [`ShardError::Closed`].
pub struct Shard<F: Fs + 'static, R: ReplicationRpc + 'static> {
    id: i64,
    pub(super) config: Rc<DirectorConfig<F, R>>,
    /// Where the shard counts itself.
    metrics: Rc<DirectorMetrics>,
    /// The context of the shard, the parent of those of its roles. Cancelled, the shard is
    /// closed, or closes once the change that is under way ends.
    pub(super) ctx: CancellationToken,
    /// None while its files aren't open: no call opened the shard since the server started,
    /// or they didn't open again after a failure, or the shard is closed.
    ///
    /// A change of the shard holds the lock alone, until it ends.
    pub(super) state: RwLock<Option<ShardState<F, R>>>,
    /// What the clients see of the shard, without the lock.
    pub(super) published: Rc<Published<F, R>>,
    /// Whether the shard has removed the snapshots of a previous run, which it does before
    /// it opens anything.
    cleaned: Cell<bool>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Drop for Shard<F, R> {
    /// No client is left to serve. What the leader published has a handle on the database, and on
    /// the quorum, whose environment has a handle on it: nothing else would free them if the shard
    /// isn't closed first, as when its server fails to start.
    fn drop(&mut self) {
        self.published.set_role(Role::NotMember);
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> fmt::Debug for Shard<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shard")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Shard<F, R> {
    /// The shard `id` of the director of `config` and `metrics`, which no call opened yet.
    /// `ctx` is its context.
    pub(crate) fn new(
        id: i64,
        config: Rc<DirectorConfig<F, R>>,
        metrics: Rc<DirectorMetrics>,
        ctx: CancellationToken,
    ) -> Self {
        Shard {
            id,
            config,
            metrics,
            ctx,
            state: RwLock::new(None),
            published: Rc::default(),
            cleaned: Cell::new(false),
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
        self.change(namespace, key_sorting, async |state| {
            let term = state.replica().term().number;
            (Some(state), Ok(term))
        })
        .await
    }

    /// Has `change` move the shard to its next role, alone. A shard that no call opened
    /// opens first, for `namespace`, with the key sorting `key_sorting` if any.
    pub(super) async fn change<T>(
        &self,
        namespace: &str,
        key_sorting: Option<Encoder>,
        change: impl AsyncFnOnce(ShardState<F, R>) -> Changed<F, R, T>,
    ) -> Result<T, ShardError> {
        let mut state = self.state.write().await;
        let before = self.take(&mut state, namespace, key_sorting).await?;
        let role = before.role();
        let (after, result) = change(before).await;
        self.put(&mut state, role, after);
        result
    }

    /// Takes what the shard has out of `state`, for a change, or opens it: the caller
    /// [puts](Self::put) back what is left.
    async fn take(
        &self,
        state: &mut Option<ShardState<F, R>>,
        namespace: &str,
        key_sorting: Option<Encoder>,
    ) -> Result<ShardState<F, R>, ShardError> {
        self.check_open()?;
        if let Some(open) = state.take() {
            return Ok(open);
        }
        let opened = self.open_files(namespace, key_sorting).await?;
        self.metrics.count_of(opened.role()).inc();
        Ok(opened)
    }

    /// Puts `after` in `state`, once the shard, which had the role `before`, changed.
    fn put(
        &self,
        state: &mut Option<ShardState<F, R>>,
        before: Role,
        after: Option<ShardState<F, R>>,
    ) {
        self.metrics.count_of(before).dec();
        match &after {
            Some(after) => self.metrics.count_of(after.role()).inc(),
            None => self.published.set_role(Role::NotMember),
        }
        *state = after;
    }

    async fn open_files(
        &self,
        namespace: &str,
        key_sorting: Option<Encoder>,
    ) -> Result<ShardState<F, R>, ShardError> {
        if !self.cleaned.get() {
            let cleaned = self.config.databases.remove_snapshots(self.id).await;
            cleaned.map_err(ShardError::Snapshots)?;
            self.cleaned.set(true);
        }
        let (config, ctx) = (Rc::clone(&self.config), self.ctx.child_token());
        let published = Rc::clone(&self.published);
        let env = ShardEnv::new(namespace, self.id, config, ctx, published);
        let replica = Replica::open(Rc::new(env), key_sorting).await?;
        tracing::info!(
            namespace,
            shard = self.id,
            term = replica.term().number,
            commit_offset = replica.log().offsets().commit_offset(),
            "Opened the shard"
        );
        Ok(replica.into())
    }

    /// What the shard has, which `state` holds, for a call that doesn't open it.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`], and [`ShardError::NotMember`]: no call opened the shard.
    pub(super) fn opened<'a>(
        &self,
        state: Option<&'a ShardState<F, R>>,
    ) -> Result<&'a ShardState<F, R>, ShardError> {
        self.check_open()?;
        state.ok_or(ShardError::NotMember)
    }

    /// The leader of the shard, which `state` holds.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`], and [`ShardError::NotLeader`]: the shard has another role, or
    /// no call opened it.
    pub(super) fn leader<'a>(
        &self,
        state: Option<&'a ShardState<F, R>>,
    ) -> Result<&'a Leader<F, R>, ShardError> {
        self.check_open()?;
        let role = Role::NotMember;
        state.ok_or(ShardError::NotLeader { role })?.leader()
    }

    /// Checks that the shard isn't closed, and doesn't close.
    ///
    /// The director closes its shards one at a time. One that waits for its turn still has its
    /// leader, but refuses to be fenced: another member may lead the shard meanwhile, and what
    /// this one has is then old.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`].
    pub(super) fn check_open(&self) -> Result<(), ShardError> {
        if self.ctx.is_cancelled() {
            return Err(ShardError::Closed);
        }
        Ok(())
    }

    /// Closes the shard, as the server shuts down. Closing it again does nothing.
    ///
    /// # Errors
    ///
    /// Those of the log and of the database, which are logged too. Both close even if one of
    /// them fails to, and the shard is closed all the same.
    pub async fn close(&self) -> Result<(), ShardError> {
        // A shard that becomes the leader, or calls a follower, ends that, and lets the lock go
        self.ctx.cancel();
        let mut state = self.state.write().await;
        let Some(open) = state.take() else {
            return Ok(());
        };
        let before = open.role();
        let closed = open.stop().await.close().await;
        self.put(&mut state, before, None);
        match &closed {
            Ok(()) => tracing::info!(shard = self.id, "Closed the shard"),
            Err(error) => {
                tracing::error!(shard = self.id, %error, "Closed the shard with error");
            }
        }
        closed
    }

    /// Deletes the shard in `term`, as Go's `DeleteShard`, with its log and its database. The
    /// caller then has the director [forget](crate::ShardDirector::remove) it.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the server shut down, or another call deleted the shard.
    /// - [`ShardError::InvalidTerm`]: the term is before the shard's.
    /// - Those of the log and of the database. What is left opens again for the next call.
    pub async fn delete(&self, namespace: &str, term: i64) -> Result<(), ShardError> {
        let mut state = self.state.write().await;
        let open = self.take(&mut state, namespace, None).await?;
        let (before, current) = (open.role(), open.replica().term().number);
        if term < current {
            tracing::warn!(
                namespace,
                shard = self.id,
                term = current,
                new_term = term,
                "Invalid term when deleting shard"
            );
            self.put(&mut state, before, Some(open));
            return Err(ShardError::InvalidTerm { term, current });
        }
        tracing::info!(namespace, shard = self.id, term = current, "Deleting shard");
        let deleted = open.stop().await.delete().await;
        if deleted.is_ok() {
            self.ctx.cancel();
        }
        self.put(&mut state, before, None);
        deleted.map_err(|error| error.unavailable("delete shard failed"))
    }
}

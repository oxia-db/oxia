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
use oxia_metrics::UpDownCounter;
use oxia_proto::replication::Feature;
use roble::Fs;
use tokio::sync::RwLock;

use super::{Change, ShardRole, ShardState};
use crate::director::Shared;
use crate::error::ShardError;
use crate::rpc::ReplicationRpc;
use crate::term::Role;
use crate::{Leader, Stopped, Storage};

/// A shard of a data slot on this member, as Go's leader and follower controllers.
///
/// The calls of the coordinator and of the leaders of other servers open it, as Go's
/// `GetOrCreateLeader` and `GetOrCreateFollower` do, and move it from one role to the next,
/// one at a time. Each of them must run to its end: dropped halfway, it takes what the shard
/// has with it, until another one opens the shard. The calls of the clients go to the leader,
/// together, once the change that is under way ends.
///
/// Once it is [closed](Self::close), or [deleted](Self::delete), it refuses every call, with
/// [`ShardError::Closed`].
pub struct Shard<F: Fs + 'static, R: ReplicationRpc + 'static> {
    id: i64,
    pub(super) shared: Rc<Shared<F, R>>,
    /// The context of the shard, the parent of those of its roles. Cancelled, the shard is
    /// closed, or closes once the change that is under way ends.
    ctx: CancellationToken,
    /// None while its files aren't open: no call opened the shard since the server started,
    /// or they didn't open again after a failure, or the shard is closed.
    ///
    /// A change of the shard holds the lock alone, until it ends. The calls of the clients hold
    /// it together, only until they have what they need of the leader.
    pub(super) state: RwLock<Option<ShardState<F, R>>>,
    /// Whether the shard has removed the snapshots of a previous run, which it does before
    /// it opens anything.
    cleaned: Cell<bool>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> fmt::Debug for Shard<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shard")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Shard<F, R> {
    /// The shard `id`, which no call opened yet, with what it shares with the others of its
    /// slot. `ctx` is its context.
    pub(crate) fn new(id: i64, shared: Rc<Shared<F, R>>, ctx: CancellationToken) -> Self {
        Shard {
            id,
            shared,
            ctx,
            state: RwLock::new(None),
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
            let term = state.storage().term;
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
        change: impl AsyncFnOnce(ShardState<F, R>) -> Change<F, R, T>,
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
        if self.ctx.is_cancelled() {
            return Err(ShardError::Closed);
        }
        if let Some(open) = state.take() {
            return Ok(open);
        }
        let opened = self.open_files(namespace, key_sorting).await?;
        self.counter(opened.role()).inc();
        Ok(opened)
    }

    /// Puts `after` in `state`, once the shard, which had the role `before`, changed.
    fn put(
        &self,
        state: &mut Option<ShardState<F, R>>,
        before: Role,
        after: Option<ShardState<F, R>>,
    ) {
        self.counter(before).dec();
        if let Some(after) = &after {
            self.counter(after.role()).inc();
        }
        *state = after;
    }

    /// Where a shard in `role` counts, among the leaders of the server or its followers, as
    /// Go's director counts its controllers: one that is open and doesn't lead is a
    /// follower.
    fn counter(&self, role: Role) -> &UpDownCounter {
        match role {
            Role::Leader => &self.shared.leaders_count,
            Role::NotMember | Role::Fenced | Role::Follower => &self.shared.followers_count,
        }
    }

    async fn open_files(
        &self,
        namespace: &str,
        key_sorting: Option<Encoder>,
    ) -> Result<ShardState<F, R>, ShardError> {
        if !self.cleaned.get() {
            let cleaned = self.shared.kv_factory.cleanup_snapshots(self.id).await;
            cleaned.map_err(ShardError::Snapshots)?;
            self.cleaned.set(true);
        }
        let ctx = self.ctx.child_token();
        let env = self.shared.shard_env(namespace, self.id, ctx);
        let storage = Storage::open(Rc::new(env), key_sorting).await?;
        tracing::info!(
            namespace,
            shard = self.id,
            term = storage.term,
            commit_offset = storage.watches.commit_offset(),
            "Opened the shard"
        );
        Ok(Stopped::opened(storage).into_shard())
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
        state.ok_or_else(|| self.closed_or(ShardError::NotMember))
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
        let role = Role::NotMember;
        let state = state.ok_or_else(|| self.closed_or(ShardError::NotLeader { role }))?;
        state.leader()
    }

    /// Why the shard has nothing open: it is closed, or no call opened it, which `unopened`
    /// says.
    fn closed_or(&self, unopened: ShardError) -> ShardError {
        if self.ctx.is_cancelled() {
            ShardError::Closed
        } else {
            unopened
        }
    }

    /// Records the checksum of the database, if the shard leads and has the feature, as
    /// Go's `ProposeRecordChecksum`: each member that applies the entry has the checksum of
    /// its database at the same offset. It logs whether the entry was applied, and fails no
    /// caller.
    pub(crate) async fn record_checksum(&self) {
        let (term, proposed) = {
            let state = self.state.read().await;
            let Ok(leader) = self.leader(state.as_ref()) else {
                return;
            };
            let storage = leader.storage();
            let features = storage.sm.features();
            if !features.contains(Feature::FEATURE_DB_CHECKSUM) {
                return;
            }
            (storage.term, leader.propose_record_checksum())
        };
        let recorded = async { proposed?.await };
        match recorded.await {
            Ok(_) => tracing::debug!(shard = self.id, term, "Recorded checksum"),
            Err(error) => {
                tracing::warn!(shard = self.id, term, %error, "Failed to record checksum");
            }
        }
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
        let closed = open.stop().await.storage.close().await;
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
        let (before, current) = (open.role(), open.storage().term);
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
        let deleted = open.stop().await.storage.delete().await;
        if deleted.is_ok() {
            self.ctx.cancel();
        }
        self.put(&mut state, before, None);
        deleted.map_err(|error| error.unavailable("delete shard failed"))
    }
}

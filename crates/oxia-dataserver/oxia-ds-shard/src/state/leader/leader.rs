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
//! The leader of a shard: what it has, and the calls to it that change the shard, or that only it takes.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::{CancellationToken, Promise, Tasks};
use oxia_ds_db::INVALID_TERM;
use oxia_ds_db::{DatabaseReader, DbReader, feature};
use oxia_proto::replication::Feature;
use oxia_stream::{Replies, Requests};
use roble::Fs;
use tokio::sync::{Mutex, MutexGuard};

use super::quorum::Quorum;
use super::session::Sessions;
use crate::error::ShardError;
use crate::log::Log;
use crate::replication::ReplicationProvider;
use crate::state::apply_committed::ApplyWorker;
use crate::state::fenced::{fence, truncate};
use crate::state::follower::follow;
use crate::state::storage::Storage;
use crate::traits::ShardLifecycle;
use crate::{
    FencedHead, NewFollower, NewTermConfig, Role, Shard, ShardControl, ShardReplication,
    ShardStatus, SplitRange,
};

/// A shard that leads its term: the only role that serves the clients. It proposes their
/// writes to its quorum, which its worker answers once it applied them, and reads from the
/// database.
///
/// The calls of the clients have it, and go on with it while the shard changes: the quorum and the sessions
/// refuse them once it has closed, and it has no database to read any more. It doesn't keep that open: a call
/// has a [reader](Self::db) of its own, for as long as it reads.
///
/// This is a handle, whose clones are the same leader. What runs in it has none: only parts, as the quorum.
pub(crate) struct Leader<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(super) inner: Rc<LeaderInner<F, R>>,
}

/// What a leader has.
pub(super) struct LeaderInner<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(super) shard: Shard<F, R>,
    pub(super) term: i64,
    pub(super) log: Log,
    /// For the writes.
    pub(super) quorum: Rc<Quorum<F, R>>,
    pub(super) sessions: Sessions,
    /// One member at a time joins, or is removed, in the order in which the calls came: a removal finds the
    /// member that joins before it, and a call that is repeated finds it attached.
    pub(super) joins: Mutex<()>,
    /// Whether the writes are frozen, for a split.
    pub(super) is_frozen: Cell<bool>,
    /// Whether the term has notifications.
    pub(super) notifications_enabled: bool,
    /// None once it has closed.
    pub(super) running: RefCell<Option<Running<F>>>,
}

/// What runs in a leader until it closes.
pub(super) struct Running<F: Fs> {
    pub(super) worker: ApplyWorker<F>,
    /// Those that propose on their own: the records of the checksum, and the filter of a split
    /// child. Their context is the one of the leader, the parent of the others.
    pub(super) tasks: Tasks,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Clone for Leader<F, R> {
    fn clone(&self) -> Self {
        Leader {
            inner: Rc::clone(&self.inner),
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Leader<F, R> {
    /// The database, which stays open until this is dropped: whoever waits for anything but the disk with it
    /// waits no longer than the term lasts.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the leader has closed.
    pub(crate) fn db(&self) -> Result<DbReader<F>, ShardError> {
        let running = self.inner.running.borrow();
        let role = Role::Fenced;
        let running = running.as_ref().ok_or(ShardError::NotLeader { role })?;
        Ok(running.worker.reader.clone())
    }

    /// The turn of a member that joins, or is removed. It waits no longer than `caller` lasts: only a call that has
    /// its turn goes on without its caller.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended; and [`ShardError::Cancelled`]: the caller is gone.
    pub(crate) async fn joining(
        &self,
        caller: &CancellationToken,
    ) -> Result<MutexGuard<'_, ()>, ShardError> {
        let turn = async {
            let turn = caller.run_until_cancelled(self.inner.joins.lock()).await;
            turn.ok_or(ShardError::Cancelled)
        };
        let turn = self.inner.quorum.ctx().run_until_cancelled(turn).await;
        let role = Role::Fenced;
        turn.unwrap_or(Err(ShardError::NotLeader { role }))
    }

    /// Checks that `follower`, which supports the features `supported`, supports those that
    /// the shard requires: those that its term pins, and those that its database enabled.
    fn check_features(
        &self,
        db: &DbReader<F>,
        follower: &str,
        supported: &[EnumValue<Feature>],
    ) -> Result<(), ShardError> {
        let mut required = db.term().config.features;
        required.extend(db.features().iter().map(EnumValue::from));
        required.sort_by_key(EnumValue::to_i32);
        required.dedup();
        let missing = feature::missing(required, supported);
        if missing.is_empty() {
            return Ok(());
        }
        tracing::warn!(
            namespace = self.inner.shard.inner.namespace,
            shard = self.inner.shard.inner.id,
            follower,
            term = self.inner.term,
            ?missing,
            "Rejecting follower: it does not support features required by the shard"
        );
        Err(ShardError::FollowerFeaturesMissing {
            follower: follower.to_owned(),
            features: missing,
        })
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardLifecycle<F> for Leader<F, R> {
    fn term(&self) -> i64 {
        self.inner.term
    }

    fn log(&self) -> &Log {
        &self.inner.log
    }

    /// The clients that come from now on hear that the shard doesn't lead. The proposals not applied yet fail,
    /// and are left to the next leader. It forgets what the leaders before told it: its own quorum committed
    /// since.
    async fn close(&self) -> Result<Storage<F>, ShardError> {
        let running = self.inner.running.take();
        let Running { worker, tasks } = running.ok_or(ShardError::Closed)?;
        tasks.ctx().cancel();
        let commit = self.inner.quorum.close().await;
        let db = worker.close().await;
        // The proposals of the others are answered: they end
        self.inner.sessions.close().await;
        tasks.close().await;
        let (log, db, mut commit) = (self.inner.log.clone(), db?, commit?);
        commit.forget_heard();
        Ok(Storage { log, db, commit })
    }
}

/// Of the coordinator's calls, those that only a leader takes don't wait for a change of the shard, which ends
/// them with the term. The shard [checked](Shard::leader) theirs, and has the [turn](Leader::joining) of a member.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardControl for Leader<F, R> {
    /// It is fenced for the others from the moment it closes.
    fn role(&self) -> Role {
        if self.inner.running.borrow().is_some() {
            Role::Leader
        } else {
            Role::Fenced
        }
    }

    /// It left the fence of its own term.
    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        if term == Some(self.inner.term) {
            let role = Role::Leader;
            return Err(ShardError::RoleInvalid { role });
        }
        fence(
            &self.inner.shard,
            self.close().await?,
            term,
            config.as_ref(),
        )
        .await
    }

    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError> {
        let (quorum, head, db) = (&self.inner.quorum, &new_follower.head, self.db()?);
        if let Some(supported) = &new_follower.features_supported {
            self.check_features(&db, &head.name, supported)?;
        }
        if let Some(observer) = &new_follower.observer {
            if observer.split_hash_range.is_some() && db.is_split_pending() {
                return Err(ShardError::SplitFilterPending);
            }
            return quorum.add_observer(quorum.ctx(), observer, head, &db).await;
        }
        if !quorum.has_room_for(&head.name).await? {
            return Err(ShardError::AllFollowersAttached);
        }
        quorum.add_follower(quorum.ctx(), head, &db).await
    }

    async fn remove_observer(
        &self,
        _: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        let quorum = &self.inner.quorum;
        quorum.remove_observer(follower, target_shard).await
    }

    async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        if frozen {
            self.inner.is_frozen.set(true);
        }
        let head_offset = self.inner.quorum.freeze(frozen).await?;
        if !frozen {
            self.inner.is_frozen.set(false);
        }
        tracing::info!(
            namespace = self.inner.shard.inner.namespace,
            shard = self.inner.shard.inner.id,
            frozen,
            term,
            head_offset,
            "Set shard write-freeze"
        );
        Ok(head_offset)
    }

    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        let Ok(db) = self.db() else {
            return Ok(ShardStatus::of_member(
                self.role(),
                self.inner.term,
                &self.inner.log,
            ));
        };
        Ok(ShardStatus {
            term: self.inner.term,
            role: Role::Leader,
            head_offset: self.inner.log.durable_offset(),
            commit_offset: self.inner.quorum.committed.get(),
            term_features: Some(db.term().config.features),
            stats: Some(db.stats().await),
        })
    }
}

/// It steps down for what another leader of its term asks.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReplication for Leader<F, R> {
    async fn truncate(&self, term: i64, head_offset: i64) -> Result<i64, ShardError> {
        if term != self.inner.term {
            return Err(ShardError::TermInvalid {
                term,
                current: self.inner.term,
            });
        }
        truncate(&self.inner.shard, self.close().await?, None, head_offset).await
    }

    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<Promise<Result<(), ShardError>>, ShardError> {
        if term != INVALID_TERM && term != self.inner.term {
            return Err(ShardError::TermInvalid {
                term,
                current: self.inner.term,
            });
        }
        let storage = self.close().await?;
        Ok(follow(
            &self.inner.shard,
            storage,
            split,
            false,
            (requests, replies),
        ))
    }
}

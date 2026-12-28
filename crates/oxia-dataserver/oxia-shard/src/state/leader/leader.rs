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
//! The leader of a shard: its parts, and the calls to it that change the shard, or that only it takes.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::{Promise, Tasks};
use oxia_db::{DatabaseReader, DbReader, feature};
use oxia_proto::replication::Feature;
use oxia_stream::{Replies, Requests};
use roble::Fs;

use super::quorum::Quorum;
use super::session::Sessions;
use crate::error::ShardError;
use crate::log::Log;
use crate::replication::ReplicationProvider;
use crate::state::apply_committed::ApplyWorker;
use crate::state::delete;
use crate::state::fenced::{fence, truncate};
use crate::state::follower::follow;
use crate::state::state::{check_delete, check_new_term, check_stream_term, check_term};
use crate::state::storage::Storage;
use crate::{
    FencedHead, NewFollower, NewTermConfig, Role, Shard, ShardControl, ShardReplication,
    ShardStatus, SplitRange,
};

/// A shard that leads its term: the only role that serves the clients. It proposes their
/// writes to its quorum, which its worker answers once it applied them, and reads from the
/// database.
///
/// The calls of the clients have it, and go on with it while the shard changes: the quorum and the sessions
/// refuse them once it has stopped, and it has no database to read any more. It doesn't keep that open: a call
/// has a [reader](Self::db) of its own, for as long as it reads.
pub(crate) struct Leader<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(super) shard: Shard<F, R>,
    pub(in crate::state) term: i64,
    pub(in crate::state) log: Log,
    /// For the writes.
    pub(crate) quorum: Rc<Quorum<F, R>>,
    pub(crate) sessions: Rc<Sessions>,
    /// Whether the writes are frozen, for a split.
    pub(super) is_frozen: Cell<bool>,
    /// Whether the term has notifications.
    pub(super) notifications_enabled: bool,
    /// None once it has stopped.
    pub(super) parts: RefCell<Option<LeaderParts<F>>>,
}

/// What a leader has until it stops.
pub(super) struct LeaderParts<F: Fs> {
    pub(super) worker: ApplyWorker<F>,
    /// Those that propose on their own: the records of the checksum, and the filter of a split
    /// child. Their context is the one of the leader, the parent of the others.
    pub(super) tasks: Tasks,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Leader<F, R> {
    /// The database, which stays open until this is dropped: whoever waits for anything but the disk with it
    /// waits no longer than the term lasts.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the leader has stopped.
    pub(crate) fn db(&self) -> Result<DbReader<F>, ShardError> {
        let parts = self.parts.borrow();
        let role = Role::Fenced;
        let parts = parts.as_ref().ok_or(ShardError::NotLeader { role })?;
        Ok(parts.worker.reader.clone())
    }

    /// Ends the parts of the leader, and gives the log and the database out of it. The clients that come
    /// from now on hear that the shard doesn't lead. The proposals not applied yet fail, and are
    /// left to the next leader.
    pub(super) async fn close(&self) -> Result<Storage<F>, ShardError> {
        let parts = self.parts.take();
        let LeaderParts { worker, tasks } = parts.ok_or(ShardError::Closed)?;
        tasks.ctx().cancel();
        let commit = self.quorum.close().await;
        let db = worker.stop().await;
        // The proposals of the others are answered: they end
        self.sessions.close().await;
        tasks.close().await;
        let (log, db, commit) = (self.log.clone(), db?, commit?);
        Ok(Storage { log, db, commit })
    }

    /// Ends the leader as [`close`](Self::close) does. It forgets what the leaders before told it.
    pub(in crate::state) async fn stop(&self) -> Result<Storage<F>, ShardError> {
        let mut storage = self.close().await?;
        storage.commit.forget_heard();
        Ok(storage)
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
            namespace = self.shard.inner.namespace,
            shard = self.shard.inner.id,
            follower,
            term = self.term,
            ?missing,
            "Rejecting follower: it does not support features required by the shard"
        );
        Err(ShardError::FollowerFeaturesMissing {
            follower: follower.to_owned(),
            features: missing,
        })
    }
}

/// Of the coordinator's calls, those that only a leader takes don't wait for a change of the shard, which ends
/// them with the term.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardControl for Rc<Leader<F, R>> {
    /// It is fenced for the others from the moment it stops.
    fn role(&self) -> Role {
        if self.parts.borrow().is_some() {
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
        let term = check_new_term(&self.shard, self.term, term, config.as_ref())?;
        if term == self.term {
            let role = Role::Leader;
            return Err(ShardError::RoleInvalid { role });
        }
        fence(&self.shard, self.stop().await?, term, config.as_ref()).await
    }

    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError> {
        let (quorum, head, db) = (&self.quorum, &new_follower.head, self.db()?);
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
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        check_term(term, self.term)?;
        self.quorum.remove_observer(follower, target_shard).await
    }

    async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        check_term(term, self.term)?;
        if frozen {
            self.is_frozen.set(true);
        }
        let head_offset = self.quorum.freeze(frozen).await?;
        if !frozen {
            self.is_frozen.set(false);
        }
        tracing::info!(
            namespace = self.shard.inner.namespace,
            shard = self.shard.inner.id,
            frozen,
            term,
            head_offset,
            "Set shard write-freeze"
        );
        Ok(head_offset)
    }

    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        let Ok(db) = self.db() else {
            return Ok(ShardStatus::of_member(self.role(), self.term, &self.log));
        };
        Ok(ShardStatus {
            term: self.term,
            role: Role::Leader,
            head_offset: self.log.durable_offset(),
            commit_offset: self.quorum.committed.get(),
            term_features: Some(db.term().config.features),
            stats: Some(db.stats().await),
        })
    }

    async fn delete(&self, term: i64) -> Result<(), ShardError> {
        check_delete(&self.shard, self.term, term)?;
        delete(&self.shard, self.stop().await?).await
    }
}

/// It steps down for what another leader of its term asks.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReplication for Rc<Leader<F, R>> {
    async fn truncate(&self, term: i64, head_offset: i64) -> Result<i64, ShardError> {
        check_term(term, self.term)?;
        truncate(&self.shard, self.stop().await?, None, head_offset).await
    }

    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<Promise<Result<(), ShardError>>, ShardError> {
        check_stream_term(term, self.term)?;
        let storage = self.stop().await?;
        Ok(follow(
            &self.shard,
            storage,
            split,
            false,
            (requests, replies),
        ))
    }
}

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

//! The leader of a shard: its parts, and the calls to it.

use oxia_async::Promise;
use oxia_db::DbReader;
use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::{CancellationToken, Tasks};
use oxia_db::{DatabaseReader, feature};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::session::Sessions;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::apply_committed::ApplyWorker;
use crate::state::fenced::{Fenced, check_new_term, fence};
use crate::state::follower::snapshot::SnapshotStream;
use crate::state::leader::quorum::Quorum;
use crate::state::state::{check_stream_term, check_term};
use crate::state::{OpenFiles, Outcome, State, Stream};
use crate::{FencedHead, NewFollower, NewTermConfig, Role, Shard, SplitRange};

/// A shard that leads its term: the only role that serves the clients. It proposes their
/// writes to its quorum, which its worker answers once it applied them, and reads from the
/// database.
pub(crate) struct Leader<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(super) shard: Shard<F, R>,
    pub(in crate::state) worker: ApplyWorker<F>,
    pub(super) quorum: Rc<Quorum<F, R>>,
    pub(super) sessions: Rc<Sessions>,
    /// Those that propose on their own: the records of the checksum, and the filter of a split
    /// child. Their context is the one of the leader, the parent of the others.
    pub(super) tasks: Tasks,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Leader<F, R> {
    pub(crate) fn quorum(&self) -> &Rc<Quorum<F, R>> {
        &self.quorum
    }

    /// Attaches a follower, or an observer, to the shard that leads its term, and waits for it as
    /// long as `ctx` lasts.
    ///
    /// # Errors
    ///
    /// - [`ShardError::FollowerFeaturesMissing`]: the follower doesn't support the features
    ///   that the shard requires.
    /// - [`ShardError::AllFollowersAttached`]: the replication factor has no room for
    ///   another follower.
    /// - [`ShardError::SplitFilterPending`]: the shard can't split yet.
    /// - Those of [`Quorum::add_follower`].
    pub(crate) async fn add_follower(
        &self,
        ctx: &CancellationToken,
        new_follower: &NewFollower,
    ) -> Result<(), ShardError> {
        let (quorum, head) = (&self.quorum, &new_follower.head);
        if let Some(supported) = &new_follower.features_supported {
            self.check_features(&head.name, supported)?;
        }
        if let Some(observer) = &new_follower.observer {
            if observer.split_hash_range.is_some() && self.worker.reader.is_split_pending() {
                return Err(ShardError::SplitFilterPending);
            }
            return quorum
                .add_observer(ctx, observer, head, &self.worker.reader)
                .await;
        }
        if !quorum.has_room_for(&head.name).await? {
            return Err(ShardError::AllFollowersAttached);
        }
        quorum.add_follower(ctx, head, &self.worker.reader).await
    }

    /// Checks that `follower`, which supports the features `supported`, supports those that
    /// the shard requires: those that its term pins, and those that its database enabled.
    fn check_features(
        &self,
        follower: &str,
        supported: &[EnumValue<Feature>],
    ) -> Result<(), ShardError> {
        let (shard, term) = (&self.shard, self.worker.reader.term());
        let mut required = term.config.features;
        let enabled = self.worker.reader.features();
        required.extend(enabled.iter().map(EnumValue::from));
        required.sort_by_key(EnumValue::to_i32);
        required.dedup();
        let missing = feature::missing(required, supported);
        if missing.is_empty() {
            return Ok(());
        }
        tracing::warn!(
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
            follower,
            term = term.number,
            ?missing,
            "Rejecting follower: it does not support features required by the shard"
        );
        Err(ShardError::FollowerFeaturesMissing {
            follower: follower.to_owned(),
            features: missing,
        })
    }

    /// Freezes the writes, for a split, or unfreezes them. Returns the head offset: once
    /// frozen, the last one that the split children must reach.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended.
    pub(crate) async fn freeze(&self, frozen: bool) -> Result<i64, ShardError> {
        let shard = &self.shard;
        if frozen {
            shard.set_frozen(true);
        }
        let head_offset = self.quorum.freeze(frozen).await?;
        if !frozen {
            shard.set_frozen(false);
        }
        tracing::info!(
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
            frozen,
            term = self.quorum.term(),
            head_offset,
            "Set shard write-freeze"
        );
        Ok(head_offset)
    }

    /// Ends the parts of the leader, and gives back the log and the database. The clients that come
    /// from now on hear that the shard doesn't lead. The proposals not applied yet fail, and are
    /// left to the next leader.
    pub(super) async fn close(self) -> OpenFiles<F> {
        let Leader {
            shard,
            worker,
            quorum,
            sessions,
            tasks,
        } = self;
        shard.become_fenced(quorum.term(), quorum.reader.clone());
        tasks.ctx().cancel();
        let (log, commit) = quorum.close().await;
        let db = worker.stop().await;
        // The proposals of the others are answered: they end
        sessions.close().await;
        tasks.close().await;
        (log, db, commit)
    }
}

/// It steps down for what another leader of its term asks: it stops, and goes on as a fenced one.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> State<F, R> for Leader<F, R> {
    fn reader(&self) -> &DbReader<F> {
        &self.worker.reader
    }

    /// It forgets what the leaders before told it.
    async fn stop(self) -> OpenFiles<F> {
        let (log, db, mut commit) = self.close().await;
        commit.forget_heard();
        (log, db, commit)
    }

    /// It left the fence of its own term.
    async fn new_term(
        self,
        shard: &Shard<F, R>,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Outcome<F, R, FencedHead> {
        let current = self.term();
        if let Err(error) = check_new_term(shard, current, term, config) {
            return self.refuse(error);
        }
        if term == current {
            let role = Role::Leader;
            return self.refuse(ShardError::RoleInvalid { role });
        }
        fence(shard, self.stop().await, term, config).await
    }

    async fn truncate(
        self,
        shard: &Shard<F, R>,
        term: i64,
        head_offset: i64,
    ) -> Outcome<F, R, i64> {
        if let Err(error) = check_term(term, self.term()) {
            return self.refuse(error);
        }
        let fenced = Fenced::new(shard, self.stop().await);
        fenced.truncate(shard, term, head_offset).await
    }

    async fn replicate(
        self,
        shard: &Shard<F, R>,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>> {
        if let Err(error) = check_stream_term(term, self.term()) {
            return self.refuse(error);
        }
        let fenced = Fenced::new(shard, self.stop().await);
        fenced.replicate(shard, term, split, stream).await
    }

    /// It is fenced while it waits for the first chunk, which may never come.
    async fn install_snapshot(
        self,
        shard: &Shard<F, R>,
        term: i64,
        split: Option<SplitRange>,
        stream: SnapshotStream,
    ) -> Outcome<F, R, ()> {
        if let Err(error) = check_stream_term(term, self.term()) {
            return self.refuse(error);
        }
        let fenced = Fenced::new(shard, self.stop().await);
        fenced.install_snapshot(shard, term, split, stream).await
    }
}

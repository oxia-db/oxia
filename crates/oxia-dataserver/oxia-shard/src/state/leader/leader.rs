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

use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::{CancellationToken, Promise, Tasks};
use oxia_db::{DatabaseReader, DbReader, INVALID_TERM, feature};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::session::Sessions;
use crate::change::Stream;
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::apply_committed::ApplyWorker;
use crate::state::fenced::{Fenced, check_new_term, fence};
use crate::state::leader::quorum::Quorum;
use crate::state::{Outcome, ShardRole};
use crate::storage::OpenFiles;
use crate::storage::log::{LogReader, WatchedOffset};
use crate::{FencedHead, Leadership, NewFollower, NewTermConfig, Role, SplitRange};

/// A shard that leads its term: the only role that serves the clients. It proposes their
/// writes to its quorum, which its worker answers once it applied them, and reads from the
/// database.
pub(crate) struct Leader<F: Fs, R> {
    pub(super) shard_ctx: Rc<ShardContext<F, R>>,
    /// The log, which the quorum has.
    pub(super) log: LogReader,
    pub(super) committed: WatchedOffset,
    pub(super) worker: ApplyWorker<F>,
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
        let (shard_ctx, term) = (&self.shard_ctx, self.worker.reader.term());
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
            namespace = shard_ctx.namespace(),
            shard = shard_ctx.id,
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
        let shard_ctx = &self.shard_ctx;
        if frozen {
            shard_ctx.freeze(true);
        }
        let head_offset = self.quorum.freeze(frozen).await?;
        if !frozen {
            shard_ctx.freeze(false);
        }
        tracing::info!(
            namespace = shard_ctx.namespace(),
            shard = shard_ctx.id,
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
            shard_ctx,
            log: reader,
            committed: _,
            worker,
            quorum,
            sessions,
            tasks,
        } = self;
        shard_ctx.become_fenced(quorum.term(), reader);
        tasks.ctx().cancel();
        let (log, commit) = quorum.close().await;
        let db = worker.stop().await;
        // The proposals of the others are answered: they end
        sessions.close().await;
        tasks.close().await;
        (log, db, commit)
    }

    /// Stops leading, for another leader of the same term, as Go's.
    async fn step_down(self) -> Fenced<F, R> {
        let shard_ctx = Rc::clone(&self.shard_ctx);
        let files = self.stop().await;
        Fenced::new(shard_ctx, files)
    }

    fn check_stream_term(&self, term: i64) -> Result<(), ShardError> {
        if term == INVALID_TERM {
            return Ok(());
        }
        self.check_term(term)
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardRole<F, R> for Leader<F, R> {
    fn shard_ctx(&self) -> &Rc<ShardContext<F, R>> {
        &self.shard_ctx
    }

    fn reader(&self) -> &DbReader<F> {
        &self.worker.reader
    }

    async fn stop(self) -> OpenFiles<F> {
        let (log, db, mut commit) = self.close().await;
        commit.forget_heard();
        (log, db, commit)
    }

    fn leader(&self) -> Result<&Leader<F, R>, ShardError> {
        Ok(self)
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Outcome<F, R, FencedHead> {
        if let Err(error) = check_new_term(&self, term, config) {
            return (Some(self.into()), Err(error));
        }
        if term == self.term() {
            // It left the fence of its term
            let role = Role::Leader;
            return (Some(self.into()), Err(ShardError::RoleInvalid { role }));
        }
        let shard_ctx = Rc::clone(&self.shard_ctx);
        let files = self.stop().await;
        fence(shard_ctx, files, term, config).await
    }

    async fn become_leader(self, _: &CancellationToken, _: &Leadership) -> Outcome<F, R, ()> {
        let role = Role::Leader;
        (Some(self.into()), Err(ShardError::RoleInvalid { role }))
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Outcome<F, R, i64> {
        if let Err(error) = self.check_term(term) {
            return (Some(self.into()), Err(error));
        }
        self.step_down().await.truncate(term, head_offset).await
    }

    async fn replicate(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>> {
        if let Err(error) = self.check_stream_term(term) {
            return (Some(self.into()), Err(error));
        }
        self.step_down().await.replicate(term, split, stream).await
    }

    async fn install_snapshot(
        self,
        ctx: &CancellationToken,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, ()> {
        if let Err(error) = self.check_stream_term(term) {
            return (Some(self.into()), Err(error));
        }
        let fenced = self.step_down().await;
        fenced.install_snapshot(ctx, term, split, stream).await
    }
}

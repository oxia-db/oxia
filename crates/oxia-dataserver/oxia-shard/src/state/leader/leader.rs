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
use oxia_async::{CancellationToken, Tasks};
use oxia_db::{DatabaseReader, feature};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::session::Sessions;
use crate::NewFollower;
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::apply_committed::ApplyWorker;
use crate::state::leader::quorum::Quorum;
use crate::storage::OpenFiles;

/// A shard that leads its term: the only role that serves the clients. It proposes their
/// writes to its quorum, which its worker answers once it applied them, and reads from the
/// database.
pub(crate) struct Leader<F: Fs, R> {
    pub(super) shard_ctx: Rc<ShardContext<F, R>>,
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

    /// As [`close`](Self::close), of a leader that led: it forgets what the leaders before told it.
    pub(crate) async fn stop(self) -> OpenFiles<F> {
        let (log, db, mut commit) = self.close().await;
        commit.forget_heard();
        (log, db, commit)
    }

    /// Ends the parts of the leader, and gives back the log and the database. The clients that come
    /// from now on hear that the shard doesn't lead. The proposals not applied yet fail, and are
    /// left to the next leader.
    pub(super) async fn close(self) -> OpenFiles<F> {
        let Leader {
            shard_ctx,
            worker,
            quorum,
            sessions,
            tasks,
        } = self;
        shard_ctx.become_fenced(quorum.term(), quorum.reader.clone());
        tasks.ctx().cancel();
        let (log, commit) = quorum.close().await;
        let db = worker.stop().await;
        // The proposals of the others are answered: they end
        sessions.close().await;
        tasks.close().await;
        (log, db, commit)
    }
}

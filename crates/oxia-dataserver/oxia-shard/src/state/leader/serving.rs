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

//! What a leader serves its clients with.

use std::cell::Cell;
use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::CancellationToken;
use oxia_db::{DatabaseReader, feature};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::LeaderReader;
use super::session::Sessions;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::leader::quorum::Quorum;
use crate::{NewFollower, Role, ShardStatus};

/// What a leader serves its clients with, and the calls of the coordinator that only a leader takes. A call
/// goes on with it, or with a part of it, while the shard changes: the quorum and the sessions refuse it
/// once the term ends, and the database stays open until the call drops the reader.
pub(crate) struct Serving<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// For the writes.
    pub(crate) quorum: Rc<Quorum<F, R>>,
    pub(crate) sessions: Rc<Sessions>,
    /// For the reads.
    pub(crate) reader: LeaderReader<F>,
    /// Whether the writes are frozen, for a split.
    pub(crate) is_frozen: Cell<bool>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Serving<F, R> {
    /// The status of the shard, without the statistics of its database, which take a while.
    pub(crate) fn status(&self) -> ShardStatus {
        ShardStatus {
            term: self.quorum.term(),
            role: Role::Leader,
            head_offset: self.quorum.reader.durable_offset(),
            commit_offset: self.quorum.committed.get(),
            stats: None,
            term_features: Some(self.reader.db.term().config.features),
        }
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
            if observer.split_hash_range.is_some() && self.reader.db.is_split_pending() {
                return Err(ShardError::SplitFilterPending);
            }
            return quorum
                .add_observer(ctx, observer, head, &self.reader.db)
                .await;
        }
        if !quorum.has_room_for(&head.name).await? {
            return Err(ShardError::AllFollowersAttached);
        }
        quorum.add_follower(ctx, head, &self.reader.db).await
    }

    /// Checks that `follower`, which supports the features `supported`, supports those that
    /// the shard requires: those that its term pins, and those that its database enabled.
    fn check_features(
        &self,
        follower: &str,
        supported: &[EnumValue<Feature>],
    ) -> Result<(), ShardError> {
        let (shard, term) = (self.quorum.shard(), self.reader.db.term());
        let mut required = term.config.features;
        let enabled = self.reader.db.features();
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
        let shard = self.quorum.shard();
        if frozen {
            self.is_frozen.set(true);
        }
        let head_offset = self.quorum.freeze(frozen).await?;
        if !frozen {
            self.is_frozen.set(false);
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
}

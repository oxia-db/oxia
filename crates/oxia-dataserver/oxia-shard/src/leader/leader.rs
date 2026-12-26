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
use oxia_db::{Database, INVALID_TERM, feature};
use oxia_proto::io::oxia::proto::v1::WriteRequest;
use oxia_proto::replication::Feature;
use roble::Fs;

use super::session::Sessions;
use crate::error::ShardError;
use crate::fenced::{Fenced, check_new_term, fence};
use crate::leader::quorum::{Proposal, Proposed, Quorum};
use crate::replica::Replica;
use crate::rpc::{ReplicationRpc, Stream};
use crate::shard::{Changed, ShardRole};
use crate::{FencedHead, Leadership, NewFollower, NewTermConfig, Role, ShardStatus, SplitRange};

/// A shard that leads its term: the only role that serves the clients. It proposes their
/// writes to its quorum, which its replica answers once it applied them, and reads from the
/// database.
pub(crate) struct Leader<F: Fs, R> {
    pub(super) replica: Replica<F, R>,
    pub(super) quorum: Rc<Quorum<F, R>>,
    pub(super) sessions: Rc<Sessions>,
    /// Those that propose on their own: the expiry of the sessions, the records of the
    /// checksum, and the filter of a split child. Their context is the one of the leader, the
    /// parent of the others.
    pub(super) tasks: Tasks,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Leader<F, R> {
    pub(crate) fn quorum(&self) -> &Rc<Quorum<F, R>> {
        &self.quorum
    }

    pub(crate) fn sessions(&self) -> &Rc<Sessions> {
        &self.sessions
    }

    /// Appends `request` to the log. The writes are applied, and answered, in the order in
    /// which they are proposed.
    pub(crate) fn propose_write(&self, request: WriteRequest) -> Result<Proposed, ShardError> {
        self.quorum.propose(Proposal::Write(request))
    }

    /// Attaches a follower, or an observer, to the shard that leads its term, and waits for it as
    /// long as `ctx` lasts.
    ///
    /// # Errors
    ///
    /// - [`ShardError::FollowerMissingFeatures`]: the follower doesn't support the features
    ///   that the shard requires.
    /// - [`ShardError::AllFollowersAttached`]: the replication factor has no room for
    ///   another follower.
    /// - [`ShardError::SplitFilterPending`]: the shard can't split yet.
    /// - Those of [`Quorum::add_follower`].
    pub(crate) async fn add_follower(
        &self,
        new_follower: &NewFollower,
        ctx: &CancellationToken,
    ) -> Result<(), ShardError> {
        let (quorum, head) = (&self.quorum, &new_follower.head);
        if let Some(supported) = &new_follower.features_supported {
            self.check_features(&head.name, supported)?;
        }
        if let Some(observer) = &new_follower.observer {
            if observer.split_hash_range.is_some() && self.replica.db().is_split_pending() {
                return Err(ShardError::SplitFilterPending);
            }
            return quorum
                .add_observer(observer, head, &self.replica, ctx)
                .await;
        }
        if !quorum.has_follower(&head.name) && quorum.is_full() {
            return Err(ShardError::AllFollowersAttached);
        }
        quorum.add_follower(head, &self.replica, ctx).await
    }

    /// Checks that `follower`, which supports the features `supported`, supports those that
    /// the shard requires: those that its term pins, and those that its database enabled.
    fn check_features(
        &self,
        follower: &str,
        supported: &[EnumValue<Feature>],
    ) -> Result<(), ShardError> {
        let (env, term) = (self.replica.env(), self.replica.term());
        let mut required = term.config.features.clone();
        let enabled = self.replica.db().features();
        required.extend(enabled.iter().map(EnumValue::from));
        required.sort_by_key(EnumValue::to_i32);
        required.dedup();
        let missing = feature::missing(required, supported);
        if missing.is_empty() {
            return Ok(());
        }
        tracing::warn!(
            namespace = env.namespace,
            shard = env.shard,
            follower,
            term = term.number,
            ?missing,
            "Rejecting follower: it does not support features required by the shard"
        );
        Err(ShardError::FollowerMissingFeatures {
            follower: follower.to_owned(),
            features: missing,
        })
    }

    /// Freezes the writes, for a split, or unfreezes them. Returns the head offset: once
    /// frozen, the last one that the split children must reach.
    pub(crate) async fn freeze(&self, frozen: bool) -> i64 {
        let env = self.replica.env();
        let head_offset = self.quorum.freeze(frozen).await;
        tracing::info!(
            namespace = env.namespace,
            shard = env.shard,
            frozen,
            term = self.replica.term().number,
            head_offset,
            "Set shard write-freeze"
        );
        head_offset
    }

    /// Ends the parts of the leader, and gives back the replica. The clients that come from now on
    /// hear that the shard doesn't lead. The proposals not applied yet fail, and are left to the
    /// next leader.
    pub(super) async fn close(self) -> Replica<F, R> {
        let Leader {
            mut replica,
            quorum,
            sessions,
            tasks,
        } = self;
        replica.env().published.set_role(Role::Fenced);
        sessions.stop();
        tasks.ctx().cancel();
        quorum.close().await;
        replica.stop().await;
        // The proposals of the tasks are answered: they end
        tasks.close().await;
        replica
    }

    /// Stops leading, for another leader of the same term, as Go's.
    async fn step_down(self) -> Fenced<F, R> {
        Fenced::new(self.stop().await)
    }

    fn check_stream_term(&self, term: i64) -> Result<(), ShardError> {
        if term == INVALID_TERM {
            return Ok(());
        }
        self.replica.check_term(term)
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardRole<F, R> for Leader<F, R> {
    fn replica(&self) -> &Replica<F, R> {
        &self.replica
    }

    async fn stop(self) -> Replica<F, R> {
        let replica = self.close().await;
        replica.log().offsets().forget_heard();
        replica
    }

    fn leader(&self) -> Result<&Leader<F, R>, ShardError> {
        Ok(self)
    }

    async fn status(&self) -> ShardStatus {
        let (replica, term) = (&self.replica, self.replica.term());
        ShardStatus {
            term: term.number,
            role: Role::Leader,
            head_offset: self.quorum.head_offset(),
            commit_offset: replica.log().offsets().commit_offset(),
            stats: Some(replica.db().stats().await),
            term_features: Some(term.config.features.clone()),
        }
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Changed<F, R, FencedHead> {
        if let Err(error) = check_new_term(&self.replica, term, config) {
            return (Some(self.into()), Err(error));
        }
        if term == self.replica.term().number {
            // It left the fence of its term
            let role = Role::Leader;
            return (Some(self.into()), Err(ShardError::InvalidStatus { role }));
        }
        fence(self.stop().await, term, config).await
    }

    async fn become_leader(self, _: &Leadership, _: &CancellationToken) -> Changed<F, R, ()> {
        let role = Role::Leader;
        (Some(self.into()), Err(ShardError::InvalidStatus { role }))
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Changed<F, R, i64> {
        if let Err(error) = self.replica.check_term(term) {
            return (Some(self.into()), Err(error));
        }
        self.step_down().await.truncate(term, head_offset).await
    }

    async fn replicate(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Changed<F, R, Promise<Result<(), ShardError>>> {
        if let Err(error) = self.check_stream_term(term) {
            return (Some(self.into()), Err(error));
        }
        self.step_down().await.replicate(term, split, stream).await
    }

    async fn install_snapshot(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
        ctx: &CancellationToken,
    ) -> Changed<F, R, ()> {
        if let Err(error) = self.check_stream_term(term) {
            return (Some(self.into()), Err(error));
        }
        let fenced = self.step_down().await;
        fenced.install_snapshot(term, split, stream, ctx).await
    }
}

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
use oxia_async::{Promise, Tasks};
use oxia_db::{INVALID_TERM, feature};
use oxia_proto::io::oxia::proto::v1::WriteRequest;
use oxia_proto::proto::{ControlRequest, RecordChecksumRequest};
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::controller::lead::session_manager::Sessions;
use crate::controller::term::{
    FencedHead, Leadership, NewFollower, Role, ShardStatus, SplitRange, TermConfig,
};
use crate::error::ShardError;
use crate::quorum::{Proposed, Quorum};
use crate::replica::{Replica, Stream};
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::shard::stopped::check_new_term;
use crate::shard::{Change, Fenced, ShardRole, Stopped, Storage};
use crate::sm::proposal::{control_entry_value, write_entry_value};

/// A shard that leads its term: the only role that serves the clients. It proposes their
/// writes to its quorum, whose [`Local`](crate::replica::Local) answers them once they are
/// applied, and reads from the state machine.
pub(in crate::shard) struct Leader<F: Fs, R> {
    pub(super) storage: Storage<F, R>,
    pub(super) local: Replica,
    pub(super) quorum: Rc<Quorum<F, R>>,
    pub(super) sessions: Rc<Sessions>,
    /// Those that propose on their own: the expiry of the sessions, and the filter of a
    /// split child. Their context is the one of the leader, the parent of the others.
    pub(super) tasks: Tasks,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Leader<F, R> {
    pub(in crate::shard) fn quorum(&self) -> &Rc<Quorum<F, R>> {
        &self.quorum
    }

    pub(in crate::shard) fn sessions(&self) -> &Rc<Sessions> {
        &self.sessions
    }

    /// Appends `request` to the log. The writes are applied, and answered, in the order in
    /// which they are proposed.
    pub(in crate::shard) fn propose_write(
        &self,
        request: WriteRequest,
    ) -> Result<Proposed, ShardError> {
        self.quorum.propose(|_| write_entry_value(request))
    }

    /// Proposes to record the checksum of the database, if the shard has the feature: each
    /// member has the one of the same offset then.
    pub(in crate::shard) fn propose_record_checksum(&self) -> Result<Proposed, ShardError> {
        let value = ControlRequest {
            value: RecordChecksumRequest::default().into(),
            ..ControlRequest::default()
        };
        self.quorum.propose(|_| control_entry_value(value))
    }

    /// Attaches a follower, or an observer, to the shard that leads its term.
    ///
    /// # Errors
    ///
    /// - [`ShardError::FollowerMissingFeatures`]: the follower doesn't support the features
    ///   that the shard requires.
    /// - [`ShardError::AllFollowersAttached`]: the replication factor has no room for
    ///   another follower.
    /// - [`ShardError::SplitFilterPending`]: the shard can't split yet.
    /// - Those of [`Quorum::add_follower`].
    pub(in crate::shard) async fn add_follower(
        &self,
        new_follower: &NewFollower,
    ) -> Result<(), ShardError> {
        if let Some(supported) = &new_follower.features_supported {
            self.check_features(&new_follower.head.name, supported)?;
        }
        if let Some(observer) = &new_follower.observer {
            let filter = self.storage.sm.deferred_split_filter();
            if observer.split_hash_range.is_some() && filter.is_some() {
                return Err(ShardError::SplitFilterPending);
            }
            return self.quorum.add_observer(observer, &new_follower.head).await;
        }
        if !self.quorum.has_follower(&new_follower.head.name) && self.quorum.is_full() {
            return Err(ShardError::AllFollowersAttached);
        }
        self.quorum.add_follower(&new_follower.head).await
    }

    /// Checks that `follower`, which supports the features `supported`, supports those that
    /// the shard requires: those that its term pins, and those that its database enabled.
    fn check_features(
        &self,
        follower: &str,
        supported: &[EnumValue<Feature>],
    ) -> Result<(), ShardError> {
        let mut required = self.storage.options.features.clone();
        let enabled = self.storage.sm.features();
        required.extend(enabled.iter().map(EnumValue::from));
        required.sort_by_key(EnumValue::to_i32);
        required.dedup();
        let missing = feature::missing(required, supported);
        if missing.is_empty() {
            return Ok(());
        }
        tracing::warn!(
            namespace = self.storage.env.namespace,
            shard = self.storage.env.shard,
            follower,
            term = self.storage.term,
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
    pub(in crate::shard) async fn freeze(&self, frozen: bool) -> i64 {
        let head_offset = self.quorum.freeze(frozen).await;
        tracing::info!(
            namespace = self.storage.env.namespace,
            shard = self.storage.env.shard,
            frozen,
            term = self.storage.term,
            head_offset,
            "Set shard write-freeze"
        );
        head_offset
    }

    /// Stops leading, for another leader of the same term, as Go's.
    async fn step_down(self) -> Fenced<F, R> {
        Fenced::new(self.stop().await)
    }

    fn check_stream_term(&self, term: i64) -> Result<(), ShardError> {
        if term == INVALID_TERM {
            return Ok(());
        }
        self.storage.check_term(term)
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardRole<F, R> for Leader<F, R> {
    fn role(&self) -> Role {
        Role::Leader
    }

    fn storage(&self) -> &Storage<F, R> {
        &self.storage
    }

    /// The proposals not applied yet fail, and are left to the next leader.
    async fn stop(self) -> Stopped<F, R> {
        let Leader {
            storage,
            local,
            quorum,
            sessions,
            tasks,
        } = self;
        sessions.stop();
        tasks.ctx().cancel();
        quorum.close().await;
        local.close().await;
        // The proposals of the tasks are answered: they end
        tasks.close().await;
        Stopped::opened(storage)
    }

    fn leader(&self) -> Result<&Leader<F, R>, ShardError> {
        Ok(self)
    }

    async fn status(&self) -> ShardStatus {
        ShardStatus {
            term: self.storage.term,
            role: Role::Leader,
            head_offset: self.quorum.head_offset(),
            commit_offset: self.storage.watches.commit_offset(),
            stats: Some(self.storage.sm.stats().await),
            term_features: Some(self.storage.options.features.clone()),
        }
    }

    async fn new_term(self, term: i64, config: Option<&TermConfig>) -> Change<F, R, FencedHead> {
        if let Err(error) = check_new_term(&self.storage, term, config) {
            return (Some(self.into()), Err(error));
        }
        if term == self.storage.term {
            // It left the fence of its term
            let role = Role::Leader;
            return (Some(self.into()), Err(ShardError::InvalidStatus { role }));
        }
        self.stop().await.fence(term, config).await
    }

    async fn become_leader(self, _: &Leadership, _: impl Future<Output = ()>) -> Change<F, R, ()> {
        let role = Role::Leader;
        (Some(self.into()), Err(ShardError::InvalidStatus { role }))
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Change<F, R, i64> {
        if let Err(error) = self.storage.check_term(term) {
            return (Some(self.into()), Err(error));
        }
        self.step_down().await.truncate(term, head_offset).await
    }

    async fn replicate(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Change<F, R, Promise<Result<(), ShardError>>> {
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
    ) -> Change<F, R, ()> {
        if let Err(error) = self.check_stream_term(term) {
            return (Some(self.into()), Err(error));
        }
        let fenced = self.step_down().await;
        fenced.install_snapshot(term, split, stream).await
    }
}

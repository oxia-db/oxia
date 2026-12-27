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

//! The calls of the coordinator to a shard: its [`ShardControl`].

use oxia_db::{INVALID_TERM, feature};
use roble::Fs;

use crate::change::{ChangeKind, ChangeRequest};
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::{FencedHead, Leadership, NewFollower, NewTermConfig, Shard, ShardControl, ShardStatus};

/// They are changes, which wait for their turn, but for the status, which doesn't wait for the changes.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardControl for Shard<F, R> {
    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        let pinned = config.iter().flat_map(|config| &config.features).copied();
        let request = ChangeRequest {
            is_supported: feature::unsupported(pinned).is_empty(),
            key_sorting: config.as_ref().and_then(|config| config.key_sorting),
            ..ChangeRequest::new(ChangeKind::NewTerm, term.unwrap_or(INVALID_TERM))
        };
        let fenced = self.change(request, async move |state, shard, _| {
            state.new_term(shard, term, config.as_ref()).await
        });
        fenced.await
    }

    async fn become_leader(&self, leadership: Leadership) -> Result<(), ShardError> {
        let (kind, term) = (ChangeKind::BecomeLeader, leadership.term);
        let led = self.change(
            ChangeRequest::new(kind, term),
            async move |state, shard, ctx| state.become_leader(shard, ctx, &leadership).await,
        );
        led.await
    }

    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError> {
        let (kind, term) = (ChangeKind::AddFollower, new_follower.term);
        let added = self.change(
            ChangeRequest::new(kind, term),
            async move |state, shard, ctx| {
                let added = match state.leader_in(shard, term) {
                    Ok(leader) => leader.add_follower(ctx, &new_follower).await,
                    Err(error) => Err(error),
                };
                (Some(state), added)
            },
        );
        added.await
    }

    async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        let (kind, follower) = (ChangeKind::RemoveObserver, follower.to_owned());
        let removed = self.change(
            ChangeRequest::new(kind, term),
            async move |state, shard, _| {
                let removed = match state.leader_in(shard, term) {
                    Ok(leader) => {
                        let quorum = leader.quorum();
                        quorum.remove_observer(&follower, target_shard).await
                    }
                    Err(error) => Err(error),
                };
                (Some(state), removed)
            },
        );
        removed.await
    }

    async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        let kind = ChangeKind::FreezeShard;
        let head_offset = self.change(
            ChangeRequest::new(kind, term),
            async move |state, shard, _| {
                let head_offset = match state.leader_in(shard, term) {
                    Ok(leader) => leader.freeze(frozen).await,
                    Err(error) => Err(error),
                };
                (Some(state), head_offset)
            },
        );
        head_offset.await
    }

    /// As Go's follower, it doesn't wait for a change. A coordinator that takes over gives a member
    /// 3 s to say that it is in its place, and elects a leader otherwise, for which the shard would
    /// leave the install of a snapshot halfway.
    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        let mut status = self.status()?;
        if let Ok(leader) = self.leader() {
            status.stats = Some(leader.reader.stats().await);
        }
        Ok(status)
    }

    async fn delete(&self, term: i64) -> Result<(), ShardError> {
        let kind = ChangeKind::DeleteShard;
        let deleted = self.change(
            ChangeRequest::new(kind, term),
            async move |state, shard, _| state.delete(shard, term).await,
        );
        deleted.await
    }
}

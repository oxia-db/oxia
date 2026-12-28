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

use oxia_db::feature;
use roble::Fs;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::State;
use crate::{FencedHead, Leadership, NewFollower, NewTermConfig, Shard, ShardControl, ShardStatus};

/// Each that changes the shard has a task of its own, which goes on to its end also if the caller goes away. It
/// has the control of the shard first, one after the other, in the order in which they came.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardControl for Shard<F, R> {
    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        let pinned = config.iter().flat_map(|config| &config.features).copied();
        // The election needs this member. A term that the shard would refuse ends nothing
        if feature::unsupported(pinned).is_empty() && term > self.shown().0 {
            self.interrupt();
        }
        let shard = self.clone();
        let fenced = self.inner.tasks.run(async move {
            let _control = shard.inner.control.lock().await;
            let key_sorting = config.as_ref().and_then(|config| config.key_sorting);
            let ctx = shard.inner.tasks.ctx().child_token();
            let state = shard.take(ctx, key_sorting).await?;
            // After the last term, it is one that the shard refuses
            let term = term.unwrap_or(state.term().wrapping_add(1));
            let (next, fenced) = state.new_term(&shard, term, config.as_ref()).await;
            shard.put(next);
            fenced
        });
        fenced.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn become_leader(&self, leadership: Leadership) -> Result<(), ShardError> {
        let ctx = self.inner.tasks.ctx().child_token();
        // As Go's, it ends with its call
        let _ends_with_its_call = ctx.clone().drop_guard();
        let shard = self.clone();
        let led = self.inner.tasks.run(async move {
            let _control = shard.inner.control.lock().await;
            let state = shard.take(ctx.clone(), None).await?;
            let (next, led) = state.become_leader(&shard, &ctx, &leadership).await;
            shard.put(next);
            led
        });
        led.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError> {
        let ctx = self.inner.tasks.ctx().child_token();
        // As Go's, it ends with its call
        let _ends_with_its_call = ctx.clone().drop_guard();
        let shard = self.clone();
        let added = self.inner.tasks.run(async move {
            let _control = shard.inner.control.lock().await;
            let leader = shard.leader_in(new_follower.term)?;
            let term = leader.quorum.ctx().clone();
            let added = term.run_until_cancelled(leader.add_follower(&ctx, &new_follower));
            added.await.unwrap_or(Err(ShardError::Cancelled))
        });
        added.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        let (shard, follower) = (self.clone(), follower.to_owned());
        let removed = self.inner.tasks.run(async move {
            let _control = shard.inner.control.lock().await;
            let leader = shard.leader_in(term)?;
            let removed = leader.quorum.remove_observer(&follower, target_shard);
            removed.await
        });
        removed.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        let shard = self.clone();
        let head_offset = self.inner.tasks.run(async move {
            let _control = shard.inner.control.lock().await;
            shard.leader_in(term)?.freeze(frozen).await
        });
        head_offset.await.unwrap_or(Err(ShardError::Closed))
    }

    /// As Go's follower, it doesn't wait for a change. A coordinator that takes over gives a member
    /// 3 s to say that it is in its place, and elects a leader otherwise, for which the shard would
    /// leave the install of a snapshot halfway.
    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        let mut status = self.inner.state.borrow().status()?;
        if let Ok(leader) = self.leader() {
            status.stats = Some(leader.reader.stats().await);
        }
        Ok(status)
    }

    async fn delete(&self, term: i64) -> Result<(), ShardError> {
        // A split that starts over deletes members that may still be installing a snapshot
        if Some(term) >= self.shown().0 {
            self.interrupt();
        }
        let shard = self.clone();
        let deleted = self.inner.tasks.run(async move {
            let _control = shard.inner.control.lock().await;
            let ctx = shard.inner.tasks.ctx().child_token();
            let state = shard.take(ctx, None).await?;
            let (next, deleted) = state.delete(&shard, term).await;
            shard.put(next);
            deleted
        });
        deleted.await.unwrap_or(Err(ShardError::Closed))
    }
}

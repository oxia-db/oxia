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

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::{FencedHead, Leadership, NewTermConfig, Shard, ShardControl, ShardStatus};

/// They change the shard, in their turn, but for the status, which doesn't wait for the changes.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardControl for Shard<F, R> {
    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        let key_sorting = config.as_ref().and_then(|config| config.key_sorting);
        self.ensure_open(key_sorting).await?;
        let pinned = config.iter().flat_map(|config| &config.features).copied();
        // The election needs this member. A term that the shard would refuse ends nothing
        if feature::unsupported(pinned).is_empty() && term > self.shown().0 {
            self.end_waits();
        }
        let turn = self.turn().await?;
        let said = term.unwrap_or(INVALID_TERM);
        let fenced = self.with_state(turn, "NewTerm", said, async move |state, shard| {
            state.new_term(shard, term, config.as_ref()).await
        });
        fenced.await
    }

    async fn become_leader(&self, leadership: Leadership) -> Result<(), ShardError> {
        self.ensure_open(None).await?;
        let ctx = self.inner.waits.borrow().child_token();
        // As Go's, it ends with its call
        let _ends_with_its_call = ctx.clone().drop_guard();
        let turn = self.turn().await?;
        // A leader that steps down for it would do so for nothing
        if ctx.is_cancelled() {
            return Err(self.interrupted());
        }
        let term = leadership.term;
        let led = self.with_state(turn, "BecomeLeader", term, async move |state, shard| {
            state.become_leader(shard, &ctx, &leadership).await
        });
        led.await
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
        self.ensure_open(None).await?;
        // A split that starts over deletes members that may still be installing a snapshot
        if Some(term) >= self.shown().0 {
            self.end_waits();
        }
        let turn = self.turn().await?;
        let deleted = self.with_state(turn, "DeleteShard", term, async move |state, shard| {
            state.delete(shard, term).await
        });
        deleted.await
    }
}

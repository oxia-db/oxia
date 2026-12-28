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

use std::rc::Rc;

use oxia_async::CancellationToken;
use roble::Fs;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::{
    FencedHead, Leadership, NewFollower, NewTermConfig, Role, Shard, ShardControl, ShardStatus,
};

/// Each that changes the shard has a task of its own, which goes on to its end also if the caller goes away. It
/// has the control of the shard first, one after the other, in the order in which they came, and calls the state
/// that the shard is in then. Those that only a leader takes go to it at once.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardControl for Shard<F, R> {
    fn role(&self) -> Role {
        let state = self.inner.state.borrow();
        state.as_ref().map_or(Role::NotMember, |state| state.role())
    }

    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        let shard = self.clone();
        let fenced = self.inner.tasks.run(async move {
            let _control = shard.control().await?;
            let key_sorting = config.as_ref().and_then(|config| config.key_sorting);
            shard.state(key_sorting).await?.new_term(term, config).await
        });
        fenced.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn become_leader(
        &self,
        ctx: &CancellationToken,
        leadership: Leadership,
    ) -> Result<(), ShardError> {
        let (shard, ctx) = (self.clone(), ctx.clone());
        let term = leadership.term;
        let led = self.inner.tasks.run(async move {
            let _control = shard.control().await?;
            // Its call is gone. A leader that steps down for it would do so for nothing
            if ctx.is_cancelled() {
                return Err(ShardError::Cancelled);
            }
            let state = shard.state(None).await?;
            // Apart: the task has room for the election otherwise, the largest change, and to move it takes most
            // of a stack without optimizations
            let led = Box::pin(state.become_leader(&ctx, leadership)).await;
            // Its caller logs a failure, but this one has gone
            if let Err(error) = &led
                && ctx.is_cancelled()
            {
                let (namespace, shard) = (&shard.inner.namespace, shard.inner.id);
                tracing::warn!(namespace, shard, term, %error, "BecomeLeader failed");
            }
            led
        });
        led.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError> {
        let leader = self.leader(Some(new_follower.term))?;
        leader.add_follower(new_follower).await
    }

    async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        let leader = self.leader(Some(term))?;
        leader.remove_observer(term, follower, target_shard).await
    }

    async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        self.leader(Some(term))?.freeze(term, frozen).await
    }

    /// As Go's follower, it doesn't wait for a change. A coordinator that takes over gives a member
    /// 3 s to say that it is in its place, and elects a leader otherwise.
    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        let state = self.inner.state.borrow().as_ref().map(Rc::clone);
        state.ok_or(ShardError::NotMember)?.get_status().await
    }

    async fn delete(&self, term: i64) -> Result<(), ShardError> {
        let shard = self.clone();
        let deleted = self.inner.tasks.run(async move {
            let _control = shard.control().await?;
            shard.state(None).await?.delete(term).await
        });
        deleted.await.unwrap_or(Err(ShardError::Closed))
    }
}

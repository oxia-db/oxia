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

use oxia_async::{CancellationToken, Tasks};
use oxia_db::{INVALID_TERM, feature};
use roble::Fs;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::traits::ShardLifecycle;
use crate::{
    FencedHead, Leadership, NewFollower, NewTermConfig, Role, Shard, ShardControl, ShardStatus,
};

/// Each that changes the shard has a task of its own, which goes on to its end also if the caller goes away. It
/// has the control of the shard first, one after the other, in the order in which they came, and calls the state
/// that the shard is in then. What is the same in every state is here. Those that only a leader takes go to it
/// at once.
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
        let pinned = config.iter().flat_map(|config| &config.features);
        let unsupported = feature::unsupported(pinned.copied());
        // A term that the shard would refuse ends nothing
        if unsupported.is_empty() {
            // Without a number, it is the term after the one that the shard shows
            let shown = self.inner.state.borrow().as_ref().map(|state| state.term());
            let next = shown.unwrap_or(INVALID_TERM).wrapping_add(1);
            self.end_election(term.unwrap_or(next));
        }
        let shard = self.clone();
        let fenced = self.inner.tasks.run(async move {
            let _control = shard.control().await?;
            let key_sorting = config.as_ref().and_then(|config| config.key_sorting);
            let state = shard.state(key_sorting).await?;
            let (namespace, id, current) = (&shard.inner.namespace, shard.inner.id, state.term());
            // After the last term, it is one that the shard refuses
            let term = term.unwrap_or(current.wrapping_add(1));
            if term < current {
                tracing::warn!(
                    namespace,
                    shard = id,
                    current_term = current,
                    new_term = term,
                    "Failed to fence with invalid term"
                );
                return Err(ShardError::TermInvalid { term, current });
            }
            if !unsupported.is_empty() {
                tracing::error!(
                    namespace,
                    shard = id,
                    new_term = term,
                    ?unsupported,
                    "Rejecting new term: it pins features not supported by this binary"
                );
                let features = unsupported;
                return Err(ShardError::TermFeaturesUnsupported { term, features });
            }
            state.new_term(Some(term), config).await
        });
        fenced.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn become_leader(
        &self,
        ctx: &CancellationToken,
        leadership: Leadership,
    ) -> Result<(), ShardError> {
        let (shard, caller, term) = (self.clone(), ctx.clone(), leadership.term);
        let led = self.inner.tasks.run(async move {
            let _control = shard.control().await?;
            let state = shard.state(None).await?;
            // Its call is gone, or a later term waits. An election that the state refuses hears why
            let is_late = term == state.term() && term < shard.inner.latest_term.get();
            if caller.is_cancelled() || is_late {
                return Err(ShardError::Cancelled);
            }
            // A later term ends the election, and not what else its caller does
            let ctx = caller.child_token();
            shard.inner.election.replace(Some((term, ctx.clone())));
            // Apart: the task has room for the election otherwise, the largest change, and to move it takes most
            // of a stack without optimizations
            let led = Box::pin(state.become_leader(&ctx, leadership)).await;
            // Its caller logs a failure, but this one has gone
            if let Err(error) = &led
                && caller.is_cancelled()
            {
                let (namespace, shard) = (&shard.inner.namespace, shard.inner.id);
                tracing::warn!(namespace, shard, term, %error, "BecomeLeader failed");
            }
            led
        });
        led.await.unwrap_or(Err(ShardError::Closed))
    }

    /// Once it has its turn, it goes on without its caller: the follower truncates its log all the same, and
    /// refuses to do it again in the term. The term ends it, and so does the time that the follower has for
    /// its answer.
    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError> {
        let leader = self.leader(Some(new_follower.term))?;
        let caller = CancellationToken::new();
        let _gone_with_the_call = caller.clone().drop_guard();
        let (shard, term) = (self.inner.id, new_follower.term);
        let added = self.inner.tasks.run(async move {
            let added = async {
                let _joining = leader.joining(&caller).await?;
                leader.add_follower(new_follower).await
            };
            let added = added.await;
            if let Err(error) = &added
                && caller.is_cancelled()
            {
                tracing::warn!(shard, term, %error, "AddFollower failed");
            }
            added
        });
        added.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        let (leader, follower) = (self.leader(Some(term))?, follower.to_owned());
        let caller = CancellationToken::new();
        let _gone_with_the_call = caller.clone().drop_guard();
        let removed = self.inner.tasks.run(async move {
            let _joining = leader.joining(&caller).await?;
            leader.remove_observer(term, &follower, target_shard).await
        });
        removed.await.unwrap_or(Err(ShardError::Closed))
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
        self.end_election(term);
        let shard = self.clone();
        let deleted = self.inner.tasks.run(async move {
            let _control = shard.control().await?;
            let state = shard.state(None).await?;
            let (namespace, id, current) = (&shard.inner.namespace, shard.inner.id, state.term());
            if term < current {
                tracing::warn!(
                    namespace,
                    shard = id,
                    term = current,
                    new_term = term,
                    "Invalid term when deleting shard"
                );
                return Err(ShardError::TermInvalid { term, current });
            }
            tracing::info!(namespace, shard = id, term = current, "Deleting shard");
            let storage = state.close().await?;
            // They can take a while to go, and are no member any more: a coordinator that asks meanwhile, as
            // it adds this member again, would take them for the new one, caught up
            shard.become_closed();
            // The snapshots that load write nothing where the next shard of this id has its files. Those that
            // come later are of others, for a deletion that fails
            let others = Rc::new(Tasks::new(shard.inner.tasks.ctx().child_token()));
            let loads = shard.inner.loads.replace(others);
            loads.close().await;
            let deleted = storage.delete().await;
            deleted.map_err(|error| error.change_failed("delete shard failed"))?;
            shard.inner.tasks.ctx().cancel();
            Ok(())
        });
        deleted.await.unwrap_or(Err(ShardError::Closed))
    }
}

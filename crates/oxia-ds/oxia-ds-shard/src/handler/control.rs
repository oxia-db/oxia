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

use oxia_async::CancellationToken;
use oxia_ds_db::Database;
use roble::Fs;

use crate::error::ShardError;
use crate::shard::Storage;
use crate::state::notmember::NotMember;
use crate::transport::ReplicationProvider;
use crate::{
    FencedHead, Leadership, NewFollower, NewTermConfig, Shard, ShardControl, ShardLifecycle,
    ShardStatus,
};

/// Each that changes the shard runs on the task of its caller, who has it go on to its end, and is tracked: the close
/// and the deletion wait for it. It has the control of the shard first, one after the other, in the order in which
/// they came, and calls the state that the shard is in then. The deletion is here, as the shard deletes what it
/// opened. Those that only a leader takes call the state that the shard has now.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardControl for Shard<F, R> {
    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        let fenced = self.inner.tasks.track(async {
            let _control = self.inner.control.lock().await;
            let key_sorting = config.as_ref().and_then(|config| config.key_sorting);
            let state = self.state(key_sorting).await?;
            let (next, fenced) = state.new_term(term, config).await?;
            self.change_state(next);
            fenced
        });
        fenced.await
    }

    async fn become_leader(
        &self,
        ctx: &CancellationToken,
        leadership: Leadership,
    ) -> Result<(), ShardError> {
        let led = self.inner.tasks.track(async {
            let _control = self.inner.control.lock().await;
            // Its call is gone. A leader that steps down for it would do so for nothing
            if ctx.is_cancelled() {
                return Err(ShardError::Cancelled);
            }
            let state = self.state(None).await?;
            let (next, led) = state.become_leader(ctx, leadership).await?;
            self.change_state(next);
            led
        });
        led.await
    }

    async fn add_follower(
        &self,
        ctx: &CancellationToken,
        new_follower: NewFollower,
    ) -> Result<(), ShardError> {
        let state = self.current()?;
        let added = self.inner.tasks.track(async {
            let _joining = state.joining(new_follower.term, ctx).await?;
            state.add_follower(new_follower).await
        });
        added.await
    }

    async fn remove_observer(
        &self,
        ctx: &CancellationToken,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        let state = self.current()?;
        let removed = self.inner.tasks.track(async {
            let _joining = state.joining(term, ctx).await?;
            state.remove_observer(term, follower, target_shard).await
        });
        removed.await
    }

    async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        self.current()?.freeze(term, frozen).await
    }

    /// As Go's follower, it doesn't wait for a change. A coordinator that takes over gives a member
    /// 3 s to say that it is in its place, and elects a leader otherwise.
    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        let state = self.inner.state.borrow().clone();
        state.get_status().await
    }

    async fn delete(&self, term: i64) -> Result<(), ShardError> {
        let deleted = self.inner.tasks.track(async {
            let _control = self.inner.control.lock().await;
            let state = self.state(None).await?;
            let (namespace, id, current) = (
                &self.inner.context.namespace,
                self.inner.context.id,
                state.term(),
            );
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
            let Storage { log, db, .. } = state.close().await?;
            // They can take a while to go, and are no member any more: a coordinator that asks meanwhile, as
            // it adds this member again, would take them for the new one, caught up
            self.change_state(NotMember::new(&self.inner.context, None).into());
            // The database goes once its readers have ended, and only if the log is gone. The next call opens
            // what is left: a log without the database that has the entries before it would take those of a
            // leader, and never apply one
            let deleted = match log.delete().await {
                Ok(()) => db.delete().await.map_err(ShardError::from),
                Err(error) => {
                    // What is left if this fails too is as after a crash
                    let _ = db.close().await;
                    Err(error)
                }
            };
            deleted.map_err(|error| error.change_failed("delete shard failed"))?;
            self.inner.tasks.ctx().cancel();
            Ok(())
        });
        deleted.await?;
        // Apart from the deletion, which it waits for too: the snapshots that load remove their files, where the
        // next shard of this id has its own, before the slot forgets this one
        self.inner.tasks.close().await;
        Ok(())
    }
}

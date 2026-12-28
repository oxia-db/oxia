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

//! The calls of the leaders of other servers to a shard, what comes in from them: its
//! [`ShardReplication`]. What a leader here sends to the other members is in [`crate::replication`].

use oxia_async::Promise;
use oxia_stream::{Replies, Requests};
use roble::Fs;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::follower::snapshot;
use crate::{Shard, ShardReplication, SplitRange};

/// They change the shard as the calls of the coordinator do, each in a task of its own. A snapshot loads
/// beside them, and has the control only as it takes its place.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReplication for Shard<F, R> {
    async fn truncate(&self, term: i64, head_offset: i64) -> Result<i64, ShardError> {
        let shard = self.clone();
        let truncated = self.inner.tasks.run(async move {
            let _control = shard.control().await?;
            shard.state(None).await?.truncate(term, head_offset).await
        });
        truncated.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<Promise<Result<(), ShardError>>, ShardError> {
        let (shard, came) = (self.clone(), self.inner.state.borrow().clone());
        let started = self.inner.tasks.run(async move {
            let _control = shard.control().await?;
            shard.check_same_leader(term, came.as_deref())?;
            shard
                .state(None)
                .await?
                .append_entries(term, split, requests, replies)
                .await
        });
        started.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn install_snapshot(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let shard = self.clone();
        let installed = {
            let loads = self.inner.loads.borrow();
            let ctx = loads.ctx().clone();
            loads.run(async move {
                snapshot::install(&ctx, &shard, term, split, requests, replies).await
            })
        };
        installed.await.unwrap_or(Err(ShardError::Closed))
    }
}

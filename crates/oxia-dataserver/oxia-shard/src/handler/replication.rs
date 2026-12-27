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

use roble::Fs;

use crate::change::{ChangeKind, ChangeRequest};
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::Stream;
use crate::{Shard, ShardReplication, SplitRange};
use oxia_stream::{Replies, Requests};

/// They are changes, which wait for their turn.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReplication for Shard<F, R> {
    async fn truncate(&self, term: i64, head_offset: i64) -> Result<i64, ShardError> {
        let kind = ChangeKind::Truncate;
        let truncated = self.change(
            ChangeRequest::new(kind, term),
            async move |state, shard, _| state.truncate(shard, term, head_offset).await,
        );
        truncated.await
    }

    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let (kind, stream) = (ChangeKind::Replicate, Stream { requests, replies });
        let started = self.change(
            ChangeRequest::new(kind, term),
            async move |state, shard, _| state.replicate(shard, term, split, stream).await,
        );
        // The follower serves it, while the shard takes other calls
        let ended = started.await?;
        ended.await.unwrap_or(Err(ShardError::StreamEnded))
    }

    async fn install_snapshot(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let (kind, stream) = (ChangeKind::SendSnapshot, Stream { requests, replies });
        let installed = self.change(
            ChangeRequest::new(kind, term),
            async move |state, shard, ctx| {
                state
                    .install_snapshot(shard, ctx, term, split, stream)
                    .await
            },
        );
        installed.await
    }
}

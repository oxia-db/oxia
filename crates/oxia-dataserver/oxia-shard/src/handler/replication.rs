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

use oxia_db::INVALID_TERM;
use oxia_stream::{Replies, Requests};
use roble::Fs;
use tokio::sync::OwnedMutexGuard;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::shard::StatePlace;
use crate::state::Stream;
use crate::{Shard, ShardReplication, SplitRange};

/// They change the shard, in their turn.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReplication for Shard<F, R> {
    async fn truncate(&self, term: i64, head_offset: i64) -> Result<i64, ShardError> {
        self.ensure_open(None).await?;
        let turn = self.turn().await?;
        let truncated = self.with_state(turn, "Truncate", term, async move |state, shard| {
            state.truncate(shard, term, head_offset).await
        });
        truncated.await
    }

    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let turn = self.leader_turn(term).await?;
        let stream = Stream { requests, replies };
        let started = self.with_state(turn, "Replicate", term, async move |state, shard| {
            state.replicate(shard, term, split, stream).await
        });
        // The follower serves it, while the shard takes other calls
        let ended = started.await?;
        ended.await.unwrap_or(Err(ShardError::StreamEnded))
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// The [turn](Self::turn) of a stream or a snapshot of the leader of `term`, or of one that doesn't say
    /// it.
    ///
    /// # Errors
    ///
    /// Those of [`ensure_open`](Self::ensure_open), and [`ShardError::StreamEnded`]: the leader doesn't say
    /// its term, and the shard has a later one since it called, or leads. It is of an earlier term then: a
    /// leader calls this member only once the coordinator has had the answer to the new term.
    async fn leader_turn(&self, term: i64) -> Result<OwnedMutexGuard<StatePlace<F>>, ShardError> {
        self.ensure_open(None).await?;
        let (says_term, (term_before, led)) = (term != INVALID_TERM, self.shown());
        let turn = self.turn().await?;
        let (term_now, leads) = self.shown();
        if !says_term && (term_now > term_before || leads && !led) {
            return Err(ShardError::StreamEnded);
        }
        Ok(turn)
    }
}

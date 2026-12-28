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

use crate::state::State;
use oxia_async::CancellationToken;
use oxia_db::INVALID_TERM;
use oxia_stream::{Replies, Requests};
use roble::Fs;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::Stream;
use crate::state::follower::snapshot::SnapshotStream;
use crate::{Shard, ShardReplication, SplitRange};

/// They change the shard as the calls of the coordinator do, each in a task of its own.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReplication for Shard<F, R> {
    async fn truncate(&self, term: i64, head_offset: i64) -> Result<i64, ShardError> {
        let shard = self.clone();
        let truncated = self.inner.tasks.run(async move {
            let _control = shard.inner.control.lock().await;
            let state = shard.take(None).await?;
            let (next, truncated) = state.truncate(&shard, term, head_offset).await;
            shard.put(next);
            truncated
        });
        truncated.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let (_, came) = self.leader_came(term);
        let shard = self.clone();
        let started = self.inner.tasks.run(async move {
            let _control = shard.inner.control.lock().await;
            shard.check_still_leads(term, came)?;
            let state = shard.take(None).await?;
            let stream = Stream { requests, replies };
            let (next, started) = state.replicate(&shard, term, split, stream).await;
            shard.put(next);
            started
        });
        // The follower serves it, while the shard takes other calls
        let ended = started.await.unwrap_or(Err(ShardError::Closed))?;
        ended.await.unwrap_or(Err(ShardError::StreamEnded))
    }

    async fn install_snapshot(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let (ctx, came) = self.leader_came(term);
        let shard = self.clone();
        let installed = self.inner.tasks.run(async move {
            let _control = shard.inner.control.lock().await;
            shard.check_still_leads(term, came)?;
            // A leader that steps down for it would do so for nothing
            if ctx.is_cancelled() && !shard.inner.tasks.is_closing() {
                return Err(
                    ShardError::StreamEnded.change_failed("failed to read first snapshot chunk")
                );
            }
            let state = shard.take(None).await?;
            let stream = SnapshotStream {
                ctx,
                requests,
                replies,
            };
            let (next, installed) = state.install_snapshot(&shard, term, split, stream).await;
            shard.put(next);
            installed
        });
        installed.await.unwrap_or(Err(ShardError::Closed))
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// A stream or a snapshot of the leader of `term` came, or of one that doesn't say it: what an install of
    /// it waits for that leader in, and what the shard [shows](Self::shown) as it comes.
    ///
    /// The leader gave up on the snapshot that the shard installs, whose connection may be dead, which the
    /// server only notices after two and a half minutes, as its TCP keep-alives go unanswered: this ends
    /// it, unless it may be of an earlier leader.
    fn leader_came(&self, term: i64) -> (CancellationToken, (Option<i64>, bool)) {
        let shown = self.shown();
        if term != INVALID_TERM && Some(term) >= shown.0 {
            let next = self.inner.waits.borrow().child_token();
            self.inner.installs.replace(next).cancel();
        }
        (self.inner.installs.borrow().child_token(), shown)
    }

    /// Checks that a stream or a snapshot that doesn't say its `term`, and that came as the shard showed
    /// `came`, isn't of an earlier leader. It is if the shard has a later term since, or leads: a leader calls
    /// this member only once the coordinator has had the answer to the new term. If the files weren't open as
    /// it came, and are now, nothing tells: its leader comes again.
    ///
    /// # Errors
    ///
    /// [`ShardError::StreamEnded`]: it is.
    fn check_still_leads(&self, term: i64, came: (Option<i64>, bool)) -> Result<(), ShardError> {
        let ((term_then, led), (term_now, leads)) = (came, self.shown());
        if term == INVALID_TERM && (term_now > term_then || leads && !led) {
            return Err(ShardError::StreamEnded);
        }
        Ok(())
    }
}

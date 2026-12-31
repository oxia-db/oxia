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
//! [`ShardReplication`]. What a leader here sends to the other members is in [`crate::transport`].

use buffa::Message;
use oxia_async::Promise;
use oxia_proto::replication::SnapshotResponse;
use oxia_stream::{Replies, Requests};
use roble::Fs;

use crate::error::ShardError;
use crate::state::follower::snapshot;
use crate::transport::ReplicationProvider;
use crate::{Shard, ShardLifecycle, ShardReplication, SplitRange};

/// They change the shard as the calls of the coordinator do, and are tracked as those. A snapshot loads
/// beside them, and has the control only as it takes its place.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReplication for Shard<F, R> {
    async fn truncate(&self, term: i64, head_offset: i64) -> Result<i64, ShardError> {
        let truncated = self.inner.tasks.track(async {
            let _control = self.inner.control.lock().await;
            let state = self.state(None).await?;
            let (next, truncated) = state.truncate(term, head_offset).await?;
            self.change_state(next);
            truncated
        });
        truncated.await
    }

    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<Promise<Result<(), ShardError>>, ShardError> {
        let started = self.inner.tasks.track(async {
            let _control = self.inner.control.lock().await;
            let state = self.state(None).await?;
            let started = state.append_entries(term, split, requests, replies);
            let (next, started) = started.await?;
            self.change_state(next);
            started
        });
        started.await
    }

    async fn install_snapshot(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let installed = self.inner.tasks.track(async {
            // Without the control, as its leader can take its time, or be gone
            let loaded = snapshot::load(self, term, split, requests).await?;
            let Some(mut loaded) = loaded else {
                return Ok(());
            };
            let swapped = async {
                let _control = self.inner.control.lock().await;
                let state = self.state(None).await?;
                snapshot::swap(self, &state, term, &mut loaded).await
            };
            let swapped = swapped.await;
            // With the files that it wrote, unless they are the database now
            let _ = loaded.loader.close().await;
            let response = SnapshotResponse {
                ack_offset: swapped?,
                ..SnapshotResponse::default()
            };
            let replied = replies.send(response.encode_to_vec());
            match self.inner.tasks.ctx().run_until_cancelled(replied).await {
                Some(Ok(())) => Ok(()),
                _ => Err(ShardError::StreamEnded.change_failed("failed to send snapshot response")),
            }
        });
        installed.await
    }
}

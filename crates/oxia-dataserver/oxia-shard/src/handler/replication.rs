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

use crate::error::ShardError;
use crate::message::{REPLICATE, SEND_SNAPSHOT, ShardMessage, Stream, TRUNCATE};
use crate::replication::ReplicationProvider;
use crate::{LocalShard, ShardReplication, SplitRange};
use oxia_stream::{Replies, Requests};

/// They are messages to the event loop.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReplication for LocalShard<F, R> {
    async fn truncate(
        &self,
        namespace: &str,
        term: i64,
        head_offset: i64,
    ) -> Result<i64, ShardError> {
        self.tell(TRUNCATE, term, |answer| ShardMessage::Truncate {
            namespace: namespace.to_owned(),
            term,
            head_offset,
            answer,
        })
        .await
    }

    async fn append_entries(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let replicated = self.tell(REPLICATE, term, |answer| ShardMessage::Replicate {
            namespace: namespace.to_owned(),
            term,
            split,
            stream: Stream { requests, replies },
            answer,
        });
        // The follower serves it, while the shard takes other calls
        let ended = replicated.await?;
        ended.await.unwrap_or(Err(ShardError::StreamEnded))
    }

    async fn install_snapshot(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        self.tell(SEND_SNAPSHOT, term, |answer| {
            ShardMessage::InstallSnapshot {
                namespace: namespace.to_owned(),
                term,
                split,
                stream: Stream { requests, replies },
                answer,
            }
        })
        .await
    }
}

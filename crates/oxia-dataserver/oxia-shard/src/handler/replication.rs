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

use oxia_async::promise;
use roble::Fs;

use crate::error::ShardError;
use crate::messages::{ReplicationChange, Stream};
use crate::replication::ReplicationProvider;
use crate::{Shard, ShardReplication, SplitRange};
use oxia_stream::{Replies, Requests};

/// They are changes, which the control loop makes. A loop that has ended, or that ends, drops them, and
/// what they answer with: the shard is closed then.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReplication for Shard<F, R> {
    async fn truncate(
        &self,
        namespace: &str,
        term: i64,
        head_offset: i64,
    ) -> Result<i64, ShardError> {
        let (answer, answered) = promise();
        let change = ReplicationChange::Truncate {
            namespace: namespace.to_owned(),
            term,
            head_offset,
            answer,
        };
        let _ = self.inner.replication.send(Box::new(change));
        answered.await.unwrap_or(Err(ShardError::Closed))
    }

    async fn append_entries(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let (answer, answered) = promise();
        let change = ReplicationChange::Replicate {
            namespace: namespace.to_owned(),
            term,
            split,
            stream: Stream { requests, replies },
            answer,
        };
        let _ = self.inner.replication.send(Box::new(change));
        // The follower serves it, while the shard takes other calls
        let ended = answered.await.unwrap_or(Err(ShardError::Closed))?;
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
        let (answer, answered) = promise();
        let change = ReplicationChange::InstallSnapshot {
            namespace: namespace.to_owned(),
            term,
            split,
            stream: Stream { requests, replies },
            answer,
        };
        let _ = self.inner.replication.send(Box::new(change));
        answered.await.unwrap_or(Err(ShardError::Closed))
    }
}

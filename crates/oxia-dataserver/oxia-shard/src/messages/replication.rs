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

//! What a leader on another server asks a shard to change.

use oxia_async::Promise;
use oxia_stream::{Replies, Requests};

use super::change::{Answer, give};
use crate::SplitRange;
use crate::error::ShardError;

/// What a leader on another server asks a shard to change.
pub(crate) enum ReplicationChange {
    /// Drop the entries after `head_offset`, and follow the leader of `term`, which sends this.
    Truncate {
        namespace: String,
        term: i64,
        head_offset: i64,
        /// Told the offset of the last entry left.
        answer: Answer<i64>,
    },
    /// Take the entries of `stream`, of the leader of `term`.
    Replicate {
        namespace: String,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
        /// Told as the stream starts, with the promise of how it ends.
        answer: Answer<Promise<Result<(), ShardError>>>,
    },
    /// Put the snapshot of `stream`, of the leader of `term`, in the place of your log and of your
    /// database.
    InstallSnapshot {
        namespace: String,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
        /// Told once the shard follows with the snapshot, and has told the leader so.
        answer: Answer<()>,
    },
}

/// A stream of the leader of a shard: what it sends, and the replies to it.
#[derive(Debug)]
pub(crate) struct Stream {
    pub(crate) requests: Requests,
    pub(crate) replies: Replies,
}

impl ReplicationChange {
    /// The call that asks for it, as the server names it, for the logs.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            ReplicationChange::Truncate { .. } => "Truncate",
            ReplicationChange::Replicate { .. } => "Replicate",
            ReplicationChange::InstallSnapshot { .. } => "SendSnapshot",
        }
    }

    /// The term that the leader says, or [`INVALID_TERM`](oxia_db::INVALID_TERM).
    pub(crate) fn term(&self) -> i64 {
        match *self {
            ReplicationChange::Truncate { term, .. }
            | ReplicationChange::Replicate { term, .. }
            | ReplicationChange::InstallSnapshot { term, .. } => term,
        }
    }

    /// The namespace that a shard whose files aren't open opens them in first.
    pub(crate) fn namespace(&self) -> &str {
        match self {
            ReplicationChange::Truncate { namespace, .. }
            | ReplicationChange::Replicate { namespace, .. }
            | ReplicationChange::InstallSnapshot { namespace, .. } => namespace,
        }
    }

    /// Answers with `error`, without a change, as [`give`] does.
    pub(crate) fn refuse(self, error: ShardError) -> Result<(), ShardError> {
        match self {
            ReplicationChange::Truncate { answer, .. } => give(answer, Err(error)),
            ReplicationChange::Replicate { answer, .. } => give(answer, Err(error)),
            ReplicationChange::InstallSnapshot { answer, .. } => give(answer, Err(error)),
        }
    }
}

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

//! The calls of the leaders of other servers to a shard.

use roble::Fs;

use crate::ShardHandle;
use crate::SplitRange;
use crate::error::ShardError;
use crate::message::ShardMessage;
use crate::provider::ReplicationProvider;
use crate::stream::{Replies, Requests, Stream};

/// What the leader of a shard, on another server, calls this member with: a fenced shard, or a
/// follower. A leader of the same term steps down for it.
///
/// It is what a follower takes from its leader. What a leader calls its followers with is a
/// [`ReplicationProvider`].
pub trait ShardReplication {
    /// Truncates the log after `head_offset`, which the leader of `term` chose, as Go's `Truncate`,
    /// and makes the fenced shard a follower. Returns the offset of the last entry left. A leader
    /// of the term steps down first.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Replicating`]: a replication stream is open.
    /// - [`ShardError::InvalidStatus`]: the shard isn't fenced.
    /// - [`ShardError::InvalidTerm`]: the term isn't the shard's.
    /// - [`ShardError::TruncateBelowCommitOffset`]: the head is before the entries applied to the
    ///   database.
    /// - [`ShardError::Unavailable`]: the log failed.
    async fn truncate(
        &self,
        namespace: &str,
        term: i64,
        head_offset: i64,
    ) -> Result<i64, ShardError>;

    /// Serves the replication stream of the leader of the shard in `term`, or of a leader that
    /// doesn't send its term when it is -1, as Go's `AppendEntries`: the shard appends the entries
    /// that the leader sends, and acks them once durable, until the stream ends. A stream of the
    /// leader of the term replaces the one it opened before. A leader of the term steps down first.
    /// A stream of the parent of a split has the range of the child, `split`: the shard keeps what
    /// is in it of the entries that it applies, until its next term.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotMember`]: the shard has no term yet.
    /// - [`ShardError::InvalidTerm`]: the term isn't the shard's, or an entry's is not.
    /// - [`ShardError::Replicating`]: a leader without a term opens a stream while another is open.
    /// - [`ShardError::InvalidNextOffset`]: an entry doesn't follow the last one.
    /// - [`ShardError::StreamEnded`]: the stream was replaced, or the shard got a new term or
    ///   closed, or the leader is gone.
    /// - Those of the log.
    async fn append_entries(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError>;

    /// Installs the snapshot that the leader of `term` sends, as Go's `InstallSnapshot`: once its
    /// last chunk is there, it replaces the log and the database, answers the commit offset of the
    /// snapshot, and makes the shard a follower. Until then, an install that fails leaves the shard
    /// fenced with all that it had, and after that with the database that is on disk, whole.
    /// `split` is as for [`append_entries`](Self::append_entries).
    ///
    /// # Errors
    ///
    /// - [`ShardError::Replicating`]: a replication stream is open.
    /// - [`ShardError::InvalidTerm`]: the snapshot's term isn't the shard's.
    /// - [`ShardError::Unavailable`]: the stream, the log, the database, or the snapshot's files
    ///   failed, or a later term, a deletion or the next snapshot came as it waited for a chunk.
    async fn install_snapshot(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError>;
}

/// They are messages to the actor.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReplication for ShardHandle<F, R> {
    async fn truncate(
        &self,
        namespace: &str,
        term: i64,
        head_offset: i64,
    ) -> Result<i64, ShardError> {
        self.tell("Truncate", term, |answer| ShardMessage::Truncate {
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
        let replicated = self.tell("Replicate", term, |answer| ShardMessage::Replicate {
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
        self.tell("SendSnapshot", term, |answer| {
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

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

//! Where the log of a member matches the one of the leader, from
//! `truncateFollowerIfNeeded`.

use oxia_db::INVALID_TERM;
use oxia_proto::replication::{EntryId, TruncateRequest};
use roble::Fs;

use super::Quorum;
use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::wal::{INVALID_OFFSET, ShardLog};

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Quorum<F, R> {
    /// The last entry that `member` has in common with the leader: its log, which ended
    /// at `head`, ends there, once it is truncated if it diverges after it.
    /// [`INVALID_OFFSET`] when only a snapshot brings the member up to date.
    pub(super) async fn agree(
        &self,
        member: &str,
        shard: i64,
        head: &EntryId,
        commit_offset: Option<i64>,
    ) -> Result<i64, ShardError> {
        let env = &self.storage.env;
        let (term, log) = (self.storage.term, &self.storage.log);
        let leader_head = &self.election_head;
        tracing::debug!(
            namespace = env.namespace,
            shard = env.shard,
            term,
            follower = member,
            leader_head_term = leader_head.term,
            leader_head_offset = leader_head.offset,
            follower_head_term = head.term,
            follower_head_offset = head.offset,
            follower_commit_offset = ?commit_offset,
            "Needs truncation?"
        );
        let leader_head_offset = self.head_offset();
        if let Some(commit_offset) = commit_offset
            && commit_offset > leader_head_offset
        {
            return Err(ShardError::FollowerAhead {
                follower_commit_offset: commit_offset,
                leader_head_offset,
            });
        }
        if head.term == INVALID_TERM {
            return Ok(if self.can_stream_after(head.offset) {
                head.offset
            } else {
                INVALID_OFFSET
            });
        }
        let leader_commit_offset = self.storage.watches.commit_offset();
        if leader_head.term == INVALID_TERM && head.offset <= leader_commit_offset {
            return Ok(INVALID_OFFSET);
        }
        if head.term == leader_head.term && head.offset <= leader_head.offset {
            return Ok(head.offset);
        }
        if head.term > leader_head.term {
            return Err(ShardError::InvalidTerm {
                term: head.term,
                current: leader_head.term,
            });
        }
        let mut last_common = log.highest_entry_of_term(head.term).await?;
        if head.term == last_common.term && head.offset <= last_common.offset {
            tracing::debug!(
                namespace = env.namespace,
                shard = env.shard,
                term,
                follower = member,
                "No need to truncate follower"
            );
            return Ok(head.offset);
        }
        let first_offset = log.first_entry_offset();
        let needs_snapshot = || {
            tracing::info!(
                namespace = env.namespace,
                shard = env.shard,
                term,
                follower = member,
                ?commit_offset,
                wal_first_offset = first_offset,
                "Follower is behind the wal of the leader, sending a snapshot"
            );
            INVALID_OFFSET
        };
        if let Some(commit_offset) = commit_offset {
            let committed = commit_offset.min(head.offset);
            if committed > last_common.offset {
                // The leader has what the member committed, even if it trimmed it
                if committed + 1 < first_offset {
                    return Ok(needs_snapshot());
                }
                if head.offset == committed {
                    return Ok(head.offset);
                }
                last_common = EntryId {
                    term: INVALID_TERM,
                    offset: committed,
                    ..EntryId::default()
                };
            }
        } else if last_common.offset == INVALID_OFFSET
            && first_offset != 0
            && leader_commit_offset != INVALID_OFFSET
        {
            return Ok(needs_snapshot());
        }
        self.truncate(member, shard, last_common).await
    }

    async fn truncate(&self, member: &str, shard: i64, head: EntryId) -> Result<i64, ShardError> {
        let env = &self.storage.env;
        let request = TruncateRequest {
            namespace: env.namespace.as_bytes().to_vec(),
            shard,
            term: self.storage.term,
            head_entry_id: head.into(),
            ..TruncateRequest::default()
        };
        // The shard may close meanwhile
        let truncated = env.rpc.truncate(member, &request);
        let truncated = self.tasks.ctx().run_until_cancelled(truncated).await;
        let head = truncated.ok_or(ShardError::Closed)??.head_entry_id;
        tracing::info!(
            namespace = env.namespace,
            shard = env.shard,
            term = self.storage.term,
            follower = member,
            follower_head_term = head.term,
            follower_head_offset = head.offset,
            "Truncated follower"
        );
        Ok(head.offset)
    }

    /// Whether the entries of the log bring up to date a member whose database holds the
    /// committed entries up to `offset`, and that has no other entry, as Go's
    /// `canStreamAfter`.
    fn can_stream_after(&self, offset: i64) -> bool {
        let commit_offset = self.storage.watches.commit_offset();
        if offset == INVALID_OFFSET || offset > commit_offset {
            return false;
        }
        let first_offset = self.storage.log.first_entry_offset();
        if first_offset == INVALID_OFFSET {
            return offset == commit_offset;
        }
        offset + 1 >= first_offset
    }
}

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

use oxia_async::CancellationToken;
use oxia_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_proto::replication::{EntryId, TruncateRequest};
use roble::Fs;

use super::Quorum;
use crate::error::ShardError;
use crate::log::LogReader;
use crate::rpc::ReplicationRpc;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Quorum<F, R> {
    /// The last entry that `member` has in common with the leader: its log, which ended
    /// at `head`, ends there, once it is truncated if it diverges after it, which it waits for as
    /// long as `ctx` lasts. [`INVALID_OFFSET`] when only a snapshot brings the member up to date.
    pub(super) async fn agree(
        &self,
        member: &str,
        shard: i64,
        head: &EntryId,
        commit_offset: Option<i64>,
        ctx: &CancellationToken,
    ) -> Result<i64, ShardError> {
        let (env, term) = (&self.env, self.term);
        let (log, leader_head) = (&self.reader, &self.leader_head);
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
        let leader_head_offset = log.durable_offset();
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
        let leader_commit_offset = log.quorum_commit_offset();
        if leader_head.term == INVALID_TERM && head.offset <= leader_commit_offset {
            return Ok(INVALID_OFFSET);
        }
        if head.term == leader_head.term && head.offset <= leader_head.offset {
            return Ok(head.offset);
        }
        // A member that led a term after the leader's head, without a quorum for its entries,
        // gets them truncated below: only a term past the leader's own is invalid, or any term
        // when the leader's log has none to compare
        if head.term > term || leader_head.term == INVALID_TERM {
            return Err(ShardError::InvalidTerm {
                term: head.term,
                current: term,
            });
        }
        let mut last_common = highest_entry_of_term(log, head.term).await?;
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
        let term_mismatch = last_common.term != head.term;
        if commit_offset.is_none() && term_mismatch && head.term > leader_head.term {
            return Err(ShardError::InvalidTerm {
                term: head.term,
                current: term,
            });
        }
        let first_offset = log.first_offset();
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
            if committed > last_common.offset || term_mismatch {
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
        self.truncate(member, shard, last_common, ctx).await
    }

    async fn truncate(
        &self,
        member: &str,
        shard: i64,
        head: EntryId,
        ctx: &CancellationToken,
    ) -> Result<i64, ShardError> {
        let env = &self.env;
        let request = TruncateRequest {
            namespace: env.namespace.as_bytes().to_vec(),
            shard,
            term: self.term,
            head_entry_id: head.into(),
            ..TruncateRequest::default()
        };
        // The member may never answer
        let truncated = env.config.rpc.truncate(member, &request);
        let truncated = ctx.run_until_cancelled(truncated).await;
        let head = truncated.ok_or_else(|| env.interrupted())??.head_entry_id;
        tracing::info!(
            namespace = env.namespace,
            shard = env.shard,
            term = self.term,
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
        let commit_offset = self.reader.quorum_commit_offset();
        if offset == INVALID_OFFSET || offset > commit_offset {
            return false;
        }
        let first_offset = self.reader.first_offset();
        if first_offset == INVALID_OFFSET {
            return offset == commit_offset;
        }
        offset + 1 >= first_offset
    }
}

/// The id of the last entry of `log` that is of `term`, or of an earlier one, or the invalid one
/// if it has none, as Go's `getHighestEntryOfTerm`. The terms of the entries never go down, so it
/// finds it by a binary search, which reads the entries forward.
///
/// # Errors
///
/// Those of [`LogReader::entry_id`].
async fn highest_entry_of_term(log: &LogReader, term: i64) -> Result<EntryId, ShardError> {
    let (first, last) = (log.first_offset(), log.last_offset());
    if last == INVALID_OFFSET {
        return log.entry_id(INVALID_OFFSET).await;
    }
    // The first entry past `term` is in [low, high]: high when none is
    let (mut low, mut high) = (first, last + 1);
    while low < high {
        let middle = low + (high - low) / 2;
        if log.entry_id(middle).await?.term <= term {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    let highest = if low == first {
        INVALID_OFFSET
    } else {
        low - 1
    };
    log.entry_id(highest).await
}

#[cfg(test)]
#[path = "../../test/leader/quorum/agree.rs"]
mod tests;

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
use oxia_ds_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_proto::replication::{EntryId, TruncateRequest};
use roble::Fs;

use super::Quorum;
use crate::error::ShardError;
use crate::log::Log;
use crate::transport::ReplicationProvider;

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Quorum<F, R> {
    /// The last entry that `member` has in common with the leader: its log, which ended
    /// at `head`, ends there, once it is truncated if it diverges after it, which it waits for as
    /// long as `ctx` lasts. [`INVALID_OFFSET`] when only a snapshot brings the member up to date.
    ///
    /// The member truncates its log until the leader has its last entry: each time it drops that one at
    /// least, and none that the leader has. A Go server does it once, by the offset alone.
    pub(super) async fn agree(
        &self,
        ctx: &CancellationToken,
        member: &str,
        target_shard: i64,
        head: &EntryId,
        commit_offset: Option<i64>,
    ) -> Result<i64, ShardError> {
        let (shard, term) = (&self.shard, self.term);
        let (log, leader_head) = (&self.log, &self.leader_head);
        tracing::debug!(
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
            term,
            follower = member,
            leader_head_term = leader_head.term,
            leader_head_offset = leader_head.offset,
            follower_head_term = head.term,
            follower_head_offset = head.offset,
            follower_commit_offset = ?commit_offset,
            "Needs truncation?"
        );
        // One that heard of no committed entry can still have some
        let commit_offset = commit_offset.filter(|offset| *offset != INVALID_OFFSET);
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
        let leader_commit_offset = self.committed.get();
        if leader_head.term == INVALID_TERM && head.offset <= leader_commit_offset {
            return Ok(INVALID_OFFSET);
        }
        if head.term == leader_head.term && head.offset <= leader_head.offset {
            return Ok(head.offset);
        }
        if head.term > leader_head.term {
            return Err(ShardError::TermInvalid {
                term: head.term,
                current: leader_head.term,
            });
        }
        let mut last_common = highest_entry_of_term(log, head.term).await?;
        if head.term == last_common.term && head.offset <= last_common.offset {
            tracing::debug!(
                namespace = shard.inner.namespace,
                shard = shard.inner.id,
                term,
                follower = member,
                "No need to truncate follower"
            );
            return Ok(head.offset);
        }
        let first_offset = log.first_offset();
        let needs_snapshot = || {
            tracing::info!(
                namespace = shard.inner.namespace,
                shard = shard.inner.id,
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
        // Never past the end of its log, which it refuses
        let is_past_end = last_common.offset > head.offset;
        last_common.offset = last_common.offset.min(head.offset);
        let truncated = self.truncate(ctx, member, target_shard, last_common);
        let last = truncated.await?;
        // Its server goes by the offset alone, as Go's, and answers with the term of the leader
        let by_offset = last.term == self.term;
        if by_offset && !is_past_end {
            return Ok(last.offset);
        }
        if by_offset || last.offset >= head.offset {
            let head_offset = head.offset;
            return Err(ShardError::FollowerDiverged { head_offset });
        }
        // The leader may not have this one either. It is before `head`, so this ends
        Box::pin(self.agree(ctx, member, target_shard, &last, commit_offset)).await
    }

    async fn truncate(
        &self,
        ctx: &CancellationToken,
        member: &str,
        target_shard: i64,
        head: EntryId,
    ) -> Result<EntryId, ShardError> {
        let shard = &self.shard;
        let request = TruncateRequest {
            namespace: shard.inner.namespace.as_bytes().to_vec(),
            shard: target_shard,
            term: self.term,
            head_entry_id: head.into(),
            ..TruncateRequest::default()
        };
        // The member may never answer. Neither the term nor the caller waits for it then
        let truncated = shard
            .inner
            .config
            .replication_provider
            .truncate(member, request);
        let truncated = ctx.run_until_cancelled(truncated);
        let truncated = self.ctx().run_until_cancelled(truncated).await;
        let head = truncated.flatten().ok_or(ShardError::Cancelled)??;
        let head = head.head_entry_id.into_option().unwrap_or_default();
        tracing::info!(
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
            term = self.term,
            follower = member,
            follower_head_term = head.term,
            follower_head_offset = head.offset,
            "Truncated follower"
        );
        Ok(head)
    }

    /// Whether the entries of the log bring up to date a member whose database holds the
    /// committed entries up to `offset`, and that has no other entry, as Go's
    /// `canStreamAfter`.
    ///
    /// The leader has every committed entry, so its log tells. What it knows to be committed doesn't:
    /// until it leads, that is what its database holds, which a crash takes back to the last flush. A
    /// snapshot of that database can be older than what the member has.
    fn can_stream_after(&self, offset: i64) -> bool {
        let head_offset = self.log.durable_offset();
        if offset == INVALID_OFFSET || offset > head_offset {
            return false;
        }
        let first_offset = self.log.first_offset();
        if first_offset == INVALID_OFFSET {
            return offset == head_offset;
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
/// Those of [`Log::entry_id`].
pub(in crate::state) async fn highest_entry_of_term(
    log: &Log,
    term: i64,
) -> Result<EntryId, ShardError> {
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
#[path = "../../../test/state/leader/quorum/agree.rs"]
mod tests;

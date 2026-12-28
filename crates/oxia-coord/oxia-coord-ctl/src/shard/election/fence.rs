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

//! The fence: the members that take part in a new term, and refuse the requests of the ones before.

use oxia_proto::io::oxia::proto::v1::{DataServerIdentity, ShardMetadata};
use oxia_proto::replication::EntryId;

use crate::shard::ensemble::is_same;

#[cfg(test)]
#[path = "../../test/shard/election/fence.rs"]
mod tests;

/// A member that is fenced, as Go's `Candidate`.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct FencedMember {
    pub(super) server: DataServerIdentity,
    /// The last entry of its log.
    pub(super) head: EntryId,
    /// None if it is of a version that doesn't tell it.
    pub(super) commit_offset: Option<i64>,
}

/// Whether `fenced` are enough for an election, as the model's `IsFenceQuorum`: they have an entry of every
/// majority of the ensemble before the pending change of `shard`, which has the entries committed before
/// it, and of the ensemble, which has those committed since.
///
/// The first takes half of the members, rounded up, which is one less than a majority of an even number. The
/// second is a majority, as the leader needs one with it to commit.
fn is_quorum(shard: &ShardMetadata, fenced: &[FencedMember]) -> bool {
    let size = shard.ensemble.len();
    let is_member = |f: &&FencedMember| shard.ensemble.iter().any(|m| is_same(m, &f.server));
    let was_member = |f: &&FencedMember| {
        let change = shard.ensemble_change.as_option();
        change.is_none_or(|change| !is_same(&f.server, &change.to))
    };
    fenced.iter().filter(is_member).count() >= majority(size)
        && fenced.iter().filter(was_member).count() >= size.div_ceil(2)
}

/// The smallest number of the `size` members of an ensemble that overlaps any other majority, as Go's
/// `Majority`.
pub(in crate::shard) fn majority(size: usize) -> usize {
    size / 2 + 1
}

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

//! The choice of the leader among the members that are fenced.

use oxia_proto::io::oxia::proto::v1::{DataServerIdentity, EnsembleChangeMetadata, ShardMetadata};

use super::fence::FencedMember;
use crate::shard::ensemble::is_same;

#[cfg(test)]
#[path = "../../test/shard/election/choice.rs"]
mod tests;

/// The term of the head of a member whose log has no entry, as after a snapshot: its offset is where the database
/// ends.
const NO_TERM: i64 = -1;

/// What an election makes of a shard.
#[derive(Debug, PartialEq)]
pub(super) struct Choice {
    pub(super) leader: FencedMember,
    /// The other fenced members of the ensemble.
    pub(super) followers: Vec<FencedMember>,
    pub(super) ensemble: Vec<DataServerIdentity>,
    /// The change of the ensemble that stays pending.
    pub(super) change: Option<EnsembleChangeMetadata>,
    /// The data server that has left the ensemble, as its change is finished or undone, and still has a copy.
    pub(super) left: Option<DataServerIdentity>,
}

/// Chooses a member with the highest head entry, which has every committed entry, among `fenced`, a quorum
/// of the members of `shard`, as Go's `chooseLeader`:
///
/// - `from`, the member that the pending change removes, if it is ahead of the fenced members of the
///   ensemble: the change is undone, and it takes the place of `to` again;
/// - else one of the members of the ensemble with the highest head entry: `preferred` if it is one, or any.
///   If `to` is one, the change is finished.
///
/// A member whose log has no entry, but whose database has some, tells of what is committed. If the highest head entry
/// ends before that, no log has all of it: one of an earlier term that goes on past it has entries there that were never
/// committed. So the one without entries leads. After a split, all the members of a child may have started from a
/// snapshot, and only one that is behind have entries since. Go's election would choose that one, but its split
/// chooses the first leader of a child by itself.
///
/// Go picks any by the order of a map, often another one the next time. Here `pick` does, so that a run replays: the id
/// of the shard, and one more for each leader in a row that was chosen and didn't get to lead.
///
/// - The id spreads the leaders of the shards that one failure leaves without: the rebalancing evens them out later.
/// - A leader has to cut the log of a member that has other entries before it leads. The next one may reach a member that
///   the last one didn't.
pub(super) fn choose_leader(
    pick: usize,
    shard: &ShardMetadata,
    fenced: &[FencedMember],
    preferred: Option<&str>,
) -> Choice {
    let find = |server: &DataServerIdentity| fenced.iter().find(|f| is_same(&f.server, server));
    let head = |member: &FencedMember| (member.head.term, member.head.offset);
    let members: Vec<_> = shard.ensemble.iter().filter_map(find).collect();
    let last = fenced.iter().map(head).max();
    let snapshots = fenced.iter().map(head).filter(|(term, _)| *term == NO_TERM);
    let committed = snapshots.max();
    let is_behind = committed.map(|(_, offset)| offset) > last.map(|(_, offset)| offset);
    let best = if is_behind { committed } else { last };
    let is_best = |member: &&FencedMember| Some(head(member)) == best;
    let ties: Vec<_> = members.iter().copied().filter(is_best).collect();

    let mut ensemble = shard.ensemble.clone();
    let mut change = shard.ensemble_change.clone().into_option();
    let mut left = None;
    let from = change.as_ref().and_then(|change| find(&change.from));
    let leader = if let Some(from) = from.filter(|_| ties.is_empty()) {
        let to = change.take().map(|change| change.to);
        left = to.and_then(|to| to.into_option());
        ensemble.retain(|member| !left.as_ref().is_some_and(|to| is_same(member, to)));
        ensemble.push(from.server.clone());
        from
    } else {
        let is_finished = |change: &mut EnsembleChangeMetadata| {
            ties.iter()
                .any(|member| is_same(&member.server, &change.to))
        };
        if let Some(finished) = change.take_if(is_finished) {
            left = finished.from.into_option();
        }
        let is_preferred =
            |member: &&&FencedMember| Some(member.server.name_or_default()) == preferred;
        // A fenced member of the ensemble has the best one, unless only `from` has, which leads then
        let any = pick % ties.len();
        ties.iter().find(is_preferred).unwrap_or(&ties[any])
    };
    let is_follower = |member: &&&FencedMember| {
        !is_same(&member.server, &leader.server)
            && ensemble
                .iter()
                .any(|server| is_same(server, &member.server))
    };
    Choice {
        leader: leader.clone(),
        followers: members
            .iter()
            .filter(is_follower)
            .map(|&member| member.clone())
            .collect(),
        ensemble,
        change,
        left,
    }
}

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

//! The phase of the splits.

use super::{Change, Move, Tier};
use crate::ClusterStats;

#[cfg(test)]
#[path = "../test/plan/split.rs"]
mod tests;

/// The split of a round: that of the shard the most over its threshold, if one is, and no shard is being
/// split. It needs every member of the shard, so none is down.
pub(super) fn split_shard(stats: &ClusterStats) -> Option<Move> {
    if stats.shards().any(|shard| shard.stats.is_splitting) {
        return None;
    }
    let candidates = stats.free_shards().filter(|shard| {
        let mut members = shard.stats.ensemble.iter();
        shard.stats.is_splittable
            && shard.stats.overshoot > 1.0
            && !members.any(|&member| stats.data_servers[member].is_down)
    });
    // In hundredths of the threshold, as Go does. Of those as much over, one with a leader comes first
    let shard = candidates.min_by_key(|shard| {
        let hundredths = (shard.stats.overshoot * 100.0).ceil() as i64;
        (-hundredths, shard.stats.leader.is_none())
    })?;
    Some(Move {
        namespace: shard.namespace_name.to_owned(),
        shard: shard.id,
        change: Change::Split,
        tier: Tier::Overshoot,
    })
}

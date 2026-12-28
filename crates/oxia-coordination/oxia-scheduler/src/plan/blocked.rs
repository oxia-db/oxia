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

//! What keeps a replica where it is: the hard constraints of a replacement, which hold whatever it
//! improves.

use crate::ClusterStats;
use crate::anti_affinity::conflicts;
use crate::stats::ShardRef;

#[cfg(test)]
#[path = "../test/plan/blocked.rs"]
mod tests;

/// A replica on a removed data server that can't move to any other, for an operator to handle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Blocked {
    /// The namespace of the shard.
    pub namespace: String,
    /// The shard.
    pub shard: i64,
    /// The removed data server.
    pub data_server: String,
    /// What keeps the replica from moving to the first data server without one of its shard.
    pub obstacle: Obstacle,
}

/// Why a replica can't move to a data server, as Go's filters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Obstacle {
    /// The data server already has a replica of the shard. Of a [`Blocked`] replica: every data server of
    /// the configuration does.
    NoDataServer,
    /// The shard has a single replica: once it is replaced, no member has the data.
    SingleReplica,
    /// The data server is down, or a member of the shard that has to copy the data, or to elect.
    DataServerDown,
    /// The data server would break an anti-affinity of the namespace.
    AntiAffinity,
}

/// What keeps the replica of `shard` on `from`, one of its members, from moving to `to`, a data server of
/// the configuration, if anything does.
pub(super) fn obstacle(
    stats: &ClusterStats,
    shard: ShardRef<'_>,
    from: usize,
    to: usize,
) -> Option<Obstacle> {
    let ensemble = &shard.stats.ensemble;
    let others = ensemble.iter().copied().filter(|&member| member != from);
    let is_down = |data_server: usize| stats.data_servers[data_server].is_down;
    if ensemble.contains(&to) {
        Some(Obstacle::NoDataServer)
    } else if ensemble.len() < 2 {
        Some(Obstacle::SingleReplica)
    } else if is_down(to)
        || others.clone().any(is_down)
        // A removed data server is drained even when it is down
        || (is_down(from) && !stats.data_servers[from].is_removed)
    {
        Some(Obstacle::DataServerDown)
    } else if conflicts(stats, &shard.namespace.anti_affinities, others, to) {
        Some(Obstacle::AntiAffinity)
    } else {
        None
    }
}

/// The replicas on removed data servers that no data server can take, so that their drain can't end: such
/// as those of the only data server of a zone, with an anti-affinity on the zone. As Go's `Blocked`.
///
/// It leaves out the shards that a change or a split holds: their replicas may move later.
pub(super) fn blocked_replicas(stats: &ClusterStats) -> Vec<Blocked> {
    let mut blocked = Vec::new();
    for shard in stats.free_shards() {
        for &from in &shard.stats.ensemble {
            if !stats.data_servers[from].is_removed {
                continue;
            }
            let obstacles = stats
                .configured()
                .map(|to| obstacle(stats, shard, from, to));
            // None if one of them has no obstacle
            let obstacles: Option<Vec<_>> = obstacles.collect();
            let Some(obstacles) = obstacles else {
                continue;
            };
            let mut obstacles = obstacles.into_iter();
            let first = obstacles.find(|obstacle| *obstacle != Obstacle::NoDataServer);
            blocked.push(Blocked {
                namespace: shard.namespace_name.to_owned(),
                shard: shard.id,
                data_server: stats.data_servers[from].name.clone(),
                obstacle: first.unwrap_or(Obstacle::NoDataServer),
            });
        }
    }
    blocked
}

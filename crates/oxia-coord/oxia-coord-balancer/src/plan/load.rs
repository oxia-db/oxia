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

//! The load of the data servers, which the tiers even out.

use crate::ClusterStats;
use crate::stats::ShardRef;

#[cfg(test)]
#[path = "../test/plan/load.rs"]
mod tests;

/// How many replicas, or leaders, each data server has, as the moves picked so far leave them. A removed
/// one counts none, as what is still on it doesn't weigh on the others.
#[derive(Debug)]
pub(super) struct Load<'a> {
    stats: &'a ClusterStats,
    /// Of each namespace, by data server.
    pub(super) namespaces: Vec<Vec<i64>>,
    /// In total, by data server.
    pub(super) total: Vec<i64>,
}

impl<'a> Load<'a> {
    /// The replicas of `stats`.
    pub(super) fn of_replicas(stats: &'a ClusterStats) -> Self {
        let mut load = Self::empty(stats);
        for shard in stats.shards() {
            for &member in &shard.stats.ensemble {
                load.add(shard.namespace_index, member, 1);
            }
        }
        load
    }

    /// The leaders of `stats`.
    pub(super) fn of_leaders(stats: &'a ClusterStats) -> Self {
        let mut load = Self::empty(stats);
        for shard in stats.shards() {
            if let Some(leader) = shard.stats.leader {
                load.add(shard.namespace_index, leader, 1);
            }
        }
        load
    }

    fn empty(stats: &'a ClusterStats) -> Self {
        let none = vec![0; stats.data_servers.len()];
        Self {
            stats,
            namespaces: vec![none.clone(); stats.namespaces.len()],
            total: none,
        }
    }

    fn add(&mut self, namespace: usize, data_server: usize, count: i64) {
        if !self.stats.data_servers[data_server].is_removed {
            self.namespaces[namespace][data_server] += count;
            self.total[data_server] += count;
        }
    }

    /// Moves a replica, or the leader, of `shard`.
    pub(super) fn apply(&mut self, shard: ShardRef<'_>, from: usize, to: usize) {
        self.add(shard.namespace_index, from, -1);
        self.add(shard.namespace_index, to, 1);
    }

    /// How much a move would change the potential of the tier of its namespace, then that of the total:
    /// it lowers one if the source has at least two more than the target. As Go's `Balance.Delta`.
    ///
    /// It is the change of the sum of the squares of the counts. What is on a removed data server isn't
    /// counted, so moving it only adds to the target.
    pub(super) fn deltas(&self, namespace: usize, from: usize, to: usize) -> [i64; 2] {
        let is_removed = self.stats.data_servers[from].is_removed;
        [&self.namespaces[namespace], &self.total].map(|counts| {
            let added = 2 * counts[to] + 1;
            if is_removed {
                added
            } else {
                added - (2 * counts[from] - 1)
            }
        })
    }
}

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

//! The paths of leader transfers, for when no transfer evens out the leaders alone.
//!
//! With an anti-affinity on the zone, two data servers of a zone never share a shard. So a leader goes
//! from one to the other through a data server of another zone, which takes a leader and passes another
//! one on.

use std::collections::{BTreeSet, VecDeque};
use std::iter;

use super::Tier;
use super::leaders::Transfer;
use super::load::Load;
use crate::ClusterStats;

#[cfg(test)]
#[path = "../test/plan/leader_path.rs"]
mod tests;

/// The shortest path of `transfers` that moves a leader from a data server to one with at least two
/// fewer, through others whose counts it leaves as they are, if there is one. The last transfer of the
/// path comes first. As Go's `LeaderGraph.FindPath`.
///
/// It evens out the leaders of a namespace, or if no path does, those of all of them together. A round
/// may make only a part of it, so no transfer of the path, alone, leaves the leaders less even: neither
/// those of its namespace nor, as no one of `transfers` improves a tier alone, the total.
pub(super) fn shortest_path<'a>(
    stats: &ClusterStats,
    load: &Load<'_>,
    transfers: &[Transfer<'a>],
) -> Option<(Vec<Transfer<'a>>, Tier)> {
    // By their source, those that leave their namespace as even as it is
    let mut graph = vec![Vec::new(); stats.data_servers.len()];
    for transfer in transfers {
        let counts = &load.namespaces[transfer.shard.namespace_index];
        if counts[transfer.from] == counts[transfer.to] + 1 {
            graph[transfer.from].push(*transfer);
        }
    }
    for namespace in 0..load.namespaces.len() {
        if let Some(path) = search(stats, load, &graph, Some(namespace)) {
            return Some((path, Tier::NamespaceLeaders));
        }
    }
    let path = search(stats, load, &graph, None)?;
    Some((path, Tier::TotalLeaders))
}

/// The shortest path of `graph` within a namespace, or in all of them together: from the data servers
/// with the most leaders there to one with at least two fewer, or from those with the next most if they
/// reach none.
fn search<'a>(
    stats: &ClusterStats,
    load: &Load<'_>,
    graph: &[Vec<Transfer<'a>>],
    namespace: Option<usize>,
) -> Option<Vec<Transfer<'a>>> {
    let counts = namespace.map_or(&load.total, |namespace| &load.namespaces[namespace]);
    let levels: BTreeSet<_> = stats.configured().map(|of| counts[of]).collect();
    let lowest = *levels.first()?;
    for top in levels.into_iter().rev().take_while(|top| top - lowest >= 2) {
        let mut queue: VecDeque<_> = stats.configured().filter(|&of| counts[of] == top).collect();
        let mut is_reached = vec![false; counts.len()];
        for &start in &queue {
            is_reached[start] = true;
        }
        // The transfer that reached each data server
        let mut arrivals = vec![None; counts.len()];
        while let Some(from) = queue.pop_front() {
            for transfer in &graph[from] {
                let to = transfer.to;
                if is_reached[to]
                    || namespace
                        .is_some_and(|namespace| namespace != transfer.shard.namespace_index)
                {
                    continue;
                }
                is_reached[to] = true;
                arrivals[to] = Some(*transfer);
                if counts[to] <= top - 2 {
                    return Some(iter::successors(arrivals[to], |of| arrivals[of.from]).collect());
                }
                queue.push_back(to);
            }
        }
    }
    None
}

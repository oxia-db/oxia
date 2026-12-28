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

//! The placement of a new shard.

use oxia_proto::io::oxia::proto::v1::{DataServerIdentity, Namespace};

use crate::anti_affinity::conflicts;
use crate::error::SchedulerError;
use crate::{ClusterStats, DataServerStats, ShardStats};

#[cfg(test)]
#[path = "test/place.rs"]
mod tests;

/// Picks the ensemble of the new shard `shard` of `namespace`, as Go's `Place`, and adds the shard to
/// `stats`, so that the next one is placed beside it.
///
/// It has as many members as the replication factor of `namespace`: the data servers with the fewest
/// replicas of the namespace, then in total, then the first by name, that keep its anti-affinities. A
/// removed one is never picked, nor one that `is_eligible` refuses. One that is down can be: the election
/// of the shard waits for it.
///
/// # Errors
///
/// [`SchedulerError::DataServersMissing`] if too few fit. `stats` is then as it was.
pub fn place(
    stats: &mut ClusterStats,
    namespace: &Namespace,
    shard: i64,
    is_eligible: impl Fn(&DataServerStats) -> bool,
) -> Result<Vec<DataServerIdentity>, SchedulerError> {
    // The replicas of each data server, in the namespace and in total
    let mut replicas = vec![(0, 0); stats.data_servers.len()];
    for other in stats.shards() {
        for &member in &other.stats.ensemble {
            replicas[member].0 += usize::from(other.namespace_name == namespace.name);
            replicas[member].1 += 1;
        }
    }
    let mut candidates: Vec<_> = stats.configured().collect();
    candidates.sort_by_key(|&candidate| replicas[candidate]);

    let needed = namespace.replication_factor as usize;
    let mut ensemble = Vec::new();
    for candidate in candidates {
        if ensemble.len() == needed {
            break;
        }
        let members = ensemble.iter().copied();
        if is_eligible(&stats.data_servers[candidate])
            && !conflicts(stats, &namespace.anti_affinities, members, candidate)
        {
            ensemble.push(candidate);
        }
    }
    if ensemble.len() < needed {
        return Err(SchedulerError::DataServersMissing {
            found: ensemble.len(),
            needed,
        });
    }
    let members = ensemble.iter().map(|&member| &stats.data_servers[member]);
    let identities = members.map(|member| member.identity.clone()).collect();
    let placed = ShardStats {
        ensemble,
        ..Default::default()
    };
    let namespace = stats.namespaces.entry(namespace.name.clone()).or_default();
    namespace.shards.insert(shard, placed);
    Ok(identities)
}

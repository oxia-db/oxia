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

//! The snapshot of a cluster, which the scheduler plans on.

use std::collections::BTreeMap;

use oxia_proto::io::oxia::proto::v1::{
    AntiAffinity, ClusterConfiguration, ClusterStatus, DataServerIdentity, ShardMetadata,
    ShardStatus,
};

#[cfg(test)]
#[path = "test/stats.rs"]
mod tests;

/// The data servers and the shards of a cluster at one moment, as Go's `ClusterStats`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ClusterStats {
    /// The data servers of the configuration, and those that left it and still have a replica, in the
    /// order of their names. A shard refers to one by its index here.
    pub data_servers: Vec<DataServerStats>,
    /// The namespaces, by name.
    pub namespaces: BTreeMap<String, NamespaceStats>,
}

/// A data server.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct DataServerStats {
    /// Its name.
    pub name: String,
    /// Its name and its addresses.
    pub identity: DataServerIdentity,
    /// Its labels, which the anti-affinities compare.
    pub labels: BTreeMap<String, String>,
    /// Whether it left the cluster, and its replicas have to move to others. The configuration may have
    /// another one under its name.
    pub is_removed: bool,
    /// Whether it is down, so that no move that needs it is planned.
    pub is_down: bool,
    /// Whether it was down until recently, so that it takes no leader yet.
    pub is_recovering: bool,
}

/// A namespace.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct NamespaceStats {
    /// The anti-affinities that its shards keep.
    pub anti_affinities: Vec<AntiAffinity>,
    /// Its shards, by id, without those being deleted.
    pub shards: BTreeMap<i64, ShardStats>,
    /// How many of its shards are being deleted.
    pub deleting_shards: usize,
}

/// A shard.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ShardStats {
    /// The data servers that have its replicas, by their index in [`ClusterStats::data_servers`].
    pub ensemble: Vec<usize>,
    /// The one that leads it, if any does.
    pub leader: Option<usize>,
    /// Whether a change of its ensemble is under way.
    pub is_changing: bool,
    /// Whether a member hasn't caught up yet with the leader of the last election.
    pub is_catching_up: bool,
    /// Whether the last transfer of its leader failed, not long ago.
    pub is_quarantined: bool,
    /// Whether it is part of a split.
    pub is_splitting: bool,
    /// Whether it could be split now.
    pub is_splittable: bool,
    /// How many times over its split threshold it is: above 1, it is to be split.
    pub overshoot: f64,
}

/// A shard of a snapshot, and where it is.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ShardRef<'a> {
    /// The index of its namespace, in the order of their names.
    pub(crate) namespace_index: usize,
    pub(crate) namespace_name: &'a str,
    pub(crate) namespace: &'a NamespaceStats,
    pub(crate) id: i64,
    pub(crate) stats: &'a ShardStats,
}

impl ClusterStats {
    /// The snapshot of a cluster with this status and this configuration.
    ///
    /// What they don't say is for the caller to set: the data servers that are down, or were until
    /// recently, the shards whose last transfer failed, and the overshoot of the shards, with those that
    /// can't be split for a reason of their leader.
    #[must_use]
    pub fn new(status: &ClusterStatus, configuration: &ClusterConfiguration) -> Self {
        let mut data_servers = BTreeMap::new();
        for server in &configuration.servers {
            let name = server.name_or_default();
            // It goes on draining, with the labels that its replicas have
            let is_removed = status.has_left(name);
            let metadata = if is_removed {
                status.data_servers[name].metadata.as_option()
            } else {
                configuration.server_metadata.get(name)
            };
            let data_server = DataServerStats {
                name: name.to_owned(),
                identity: DataServerIdentity {
                    name: Some(name.to_owned()),
                    ..server.clone()
                },
                labels: metadata.map_or_default(|metadata| metadata.labels.clone()),
                is_removed,
                ..Default::default()
            };
            data_servers.insert(name, data_server);
        }
        let is_deleting = |shard: &ShardMetadata| shard.status == ShardStatus::Deleting;
        for namespace in status.namespaces.values() {
            let shards = namespace.shards.values();
            for member in shards
                .filter(|shard| !is_deleting(shard))
                .flat_map(|shard| &shard.ensemble)
            {
                let name = member.name_or_default();
                data_servers.entry(name).or_insert_with(|| {
                    // Its replicas keep its labels until they are drained
                    let stored = status.data_servers.get(name);
                    DataServerStats {
                        name: name.to_owned(),
                        identity: member.clone(),
                        labels: stored.map_or_default(|stored| stored.metadata.labels.clone()),
                        is_removed: true,
                        ..Default::default()
                    }
                });
            }
        }
        let indexes: BTreeMap<_, _> = data_servers.keys().copied().zip(0..).collect();

        let mut namespaces = BTreeMap::new();
        for (name, status) in &status.namespaces {
            let configured = configuration.namespace(name);
            let mut namespace = NamespaceStats {
                anti_affinities: configured.map_or_default(|of| of.anti_affinities.clone()),
                ..Default::default()
            };
            for (id, shard) in &status.shards {
                if is_deleting(shard) {
                    namespace.deleting_shards += 1;
                    continue;
                }
                let members = shard.ensemble.iter();
                let leader = shard.leader.as_option();
                let hash_range = &shard.int32_hash_range;
                let stats = ShardStats {
                    ensemble: members
                        .map(|member| indexes[member.name_or_default()])
                        .collect(),
                    leader: leader
                        .and_then(|leader| indexes.get(leader.name_or_default()).copied()),
                    is_changing: shard.ensemble_change.is_set(),
                    is_catching_up: !shard.ensemble_caught_up,
                    is_splitting: shard.split.is_set(),
                    is_splittable: shard.status == ShardStatus::SteadyState
                        && hash_range.max > hash_range.min
                        && shard.pending_delete_shard_nodes.is_empty(),
                    ..Default::default()
                };
                namespace.shards.insert(*id, stats);
            }
            namespaces.insert(name.clone(), namespace);
        }
        Self {
            data_servers: data_servers.into_values().collect(),
            namespaces,
        }
    }

    /// The data servers that didn't leave: only these get a replica or a leader, as what a removed one gets
    /// would have to move again.
    pub(crate) fn configured(&self) -> impl Iterator<Item = usize> {
        (0..self.data_servers.len()).filter(|&index| !self.data_servers[index].is_removed)
    }

    /// The shards, in the order of their namespaces and ids.
    pub(crate) fn shards(&self) -> impl Iterator<Item = ShardRef<'_>> {
        let namespaces = self.namespaces.iter().enumerate();
        namespaces.flat_map(|(namespace_index, (namespace_name, namespace))| {
            namespace.shards.iter().map(move |(id, stats)| ShardRef {
                namespace_index,
                namespace_name,
                namespace,
                id: *id,
                stats,
            })
        })
    }

    /// The shards that can change now, in the same order: those that no change and no split holds. A
    /// second change would race the first one, and a split reads the ensemble of its parent.
    pub(crate) fn free_shards(&self) -> impl Iterator<Item = ShardRef<'_>> {
        self.shards()
            .filter(|shard| !shard.stats.is_changing && !shard.stats.is_splitting)
    }
}

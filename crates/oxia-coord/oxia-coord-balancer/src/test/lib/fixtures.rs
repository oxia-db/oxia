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

//! The snapshots of the tests, and what a move does to them.

use oxia_proto::io::oxia::proto::v1::{AntiAffinity, DataServerIdentity};

use crate::{Change, ClusterStats, DataServerStats, Move, ShardStats};

/// A snapshot of data servers with these names, in their order, and of the `removed` ones after them.
pub(crate) fn cluster(names: &[&str], removed: &[&str]) -> ClusterStats {
    let data_server = |name: &str, is_removed| DataServerStats {
        name: name.to_owned(),
        identity: DataServerIdentity {
            internal: name.to_owned(),
            ..Default::default()
        },
        is_removed,
        ..Default::default()
    };
    let in_configuration = names.iter().map(|name| data_server(name, false));
    let data_servers = in_configuration.chain(removed.iter().map(|name| data_server(name, true)));
    let stats = ClusterStats {
        data_servers: data_servers.collect(),
        ..Default::default()
    };
    assert!(
        stats
            .data_servers
            .is_sorted_by_key(|data_server| &data_server.name)
    );
    stats
}

/// Puts each data server, in order, in a zone.
pub(crate) fn set_zones(stats: &mut ClusterStats, zones: &[&str]) {
    for (data_server, zone) in stats.data_servers.iter_mut().zip(zones) {
        data_server
            .labels
            .insert("zone".to_owned(), (*zone).to_owned());
    }
}

/// The anti-affinity on the zone.
pub(crate) fn one_per_zone() -> Vec<AntiAffinity> {
    vec![AntiAffinity {
        labels: vec!["zone".to_owned()],
        mode: "strict".to_owned(),
        ..Default::default()
    }]
}

/// Adds a shard on `ensemble`, by the names of its members, without a leader.
pub(crate) fn add_shard<'a>(
    stats: &'a mut ClusterStats,
    namespace: &str,
    id: i64,
    ensemble: &[&str],
) -> &'a mut ShardStats {
    let shard = ShardStats {
        ensemble: ensemble.iter().map(|name| index(stats, name)).collect(),
        ..Default::default()
    };
    let namespace = stats.namespaces.entry(namespace.to_owned()).or_default();
    namespace.shards.entry(id).insert_entry(shard).into_mut()
}

/// The index of a data server.
pub(crate) fn index(stats: &ClusterStats, name: &str) -> usize {
    stats
        .data_servers
        .iter()
        .position(|of| of.name == name)
        .expect(name)
}

/// The shard with this id.
pub(crate) fn shard_mut(stats: &mut ClusterStats, id: i64) -> &mut ShardStats {
    let mut namespaces = stats.namespaces.values_mut();
    namespaces
        .find_map(|namespace| namespace.shards.get_mut(&id))
        .expect("a shard with the id")
}

/// Makes a move, as if the election of a replacement kept the leader, or moved it to the new member if it
/// replaced the leader. A split leaves a shard that is no longer over its threshold.
pub(crate) fn apply(stats: &mut ClusterStats, of: &Move) {
    match &of.change {
        Change::ReplaceReplica { from, to } => {
            let (from, to) = (index(stats, &from.internal), index(stats, &to.internal));
            let shard = shard_mut(stats, of.shard);
            let place = shard.ensemble.iter().position(|&member| member == from);
            shard.ensemble[place.expect("the source is a member")] = to;
            if shard.leader == Some(from) {
                shard.leader = Some(to);
            }
        }
        Change::TransferLeader { from, to } => {
            let (from, to) = (index(stats, &from.internal), index(stats, &to.internal));
            let shard = shard_mut(stats, of.shard);
            assert_eq!(shard.leader, Some(from));
            assert!(shard.ensemble.contains(&to));
            shard.leader = Some(to);
        }
        Change::Split => shard_mut(stats, of.shard).overshoot = 0.0,
    }
}

/// Each move by its kind, its shard, and the data servers that it moves from and to.
pub(crate) fn describe(moves: &[Move]) -> Vec<String> {
    let describe = |of: &Move| match &of.change {
        Change::ReplaceReplica { from, to } => {
            format!("replace {} {} {}", of.shard, from.internal, to.internal)
        }
        Change::TransferLeader { to, .. } => format!("transfer {} {}", of.shard, to.internal),
        Change::Split => format!("split {} {}", of.namespace, of.shard),
    };
    moves.iter().map(describe).collect()
}

/// Random numbers from a seed, by SplitMix64.
pub(crate) struct Random(u64);

impl Random {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed)
    }

    /// A number below `limit`.
    pub(crate) fn below(&mut self, limit: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^= mixed >> 31;
        (mixed % limit as u64) as usize
    }

    /// True once in `times`.
    pub(crate) fn one_in(&mut self, times: usize) -> bool {
        self.below(times) == 0
    }
}

/// Up to 3 zones of up to 4 data servers, some removed or down, and up to 3 namespaces, some with an
/// anti-affinity on the zone, of up to 20 shards on random members, some changing, splitting or over
/// their split threshold.
pub(crate) fn random_cluster(random: &mut Random) -> ClusterStats {
    let mut stats = ClusterStats::default();
    for zone in 0..1 + random.below(3) {
        for of_zone in 0..1 + random.below(4) {
            let name = format!("z{zone}-{of_zone}");
            stats.data_servers.push(DataServerStats {
                identity: DataServerIdentity {
                    internal: name.clone(),
                    ..Default::default()
                },
                name,
                labels: [("zone".to_owned(), zone.to_string())].into(),
                is_removed: random.one_in(10),
                is_down: random.one_in(10),
                ..Default::default()
            });
        }
    }
    let mut id = 0;
    for namespace in 0..1 + random.below(3) {
        let namespace = stats
            .namespaces
            .entry(format!("ns-{namespace}"))
            .or_default();
        if random.one_in(2) {
            namespace.anti_affinities = one_per_zone();
        }
        for _ in 0..random.below(21) {
            let mut others: Vec<_> = (0..stats.data_servers.len()).collect();
            let replicas = 1 + random.below(others.len().min(3));
            let ensemble: Vec<_> = (0..replicas)
                .map(|_| others.swap_remove(random.below(others.len())))
                .collect();
            let leader = ensemble[random.below(replicas)];
            let shard = ShardStats {
                ensemble,
                leader: (!random.one_in(5)).then_some(leader),
                is_changing: random.one_in(10),
                is_splitting: random.one_in(20),
                is_splittable: random.one_in(2),
                overshoot: random.below(300) as f64 / 100.0,
                ..Default::default()
            };
            namespace.shards.insert(id, shard);
            id += 1;
        }
    }
    stats
}

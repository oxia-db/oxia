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

//! The rounds of the scheduler on a cluster that grows and shrinks, from a seed.
//!
//! The cluster is the two documents of the coordinator. Each round plans on a snapshot of them, and its
//! moves change them as the shards would: a replacement keeps the leader if it is still a member, and
//! makes the first member lead otherwise. A share of the moves fail: a replacement then leaves the shard
//! as it was, and a transfer does too, or elects another member.

use std::collections::{BTreeMap, BTreeSet};

use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServerIdentity, DataServerMetadata, DataServerStatus,
    Namespace, NamespaceStatus, ShardMetadata, ShardStatus,
};

use super::fixtures::{Random, one_per_zone};
use crate::{Change, ClusterStats, Move, plan};

struct Simulation {
    status: ClusterStatus,
    configuration: ClusterConfiguration,
    random: Random,
    /// The replicas that moved onto each data server since the cluster changed.
    moved: BTreeMap<String, usize>,
    failures: usize,
}

impl Simulation {
    /// Three data servers, one in each zone, with the namespaces a, b and c of 64, 32 and 3 shards, each
    /// of 3 replicas with an anti-affinity on the zone, led by a random member.
    fn new() -> Self {
        let mut simulation = Self {
            status: ClusterStatus::default(),
            configuration: ClusterConfiguration::default(),
            random: Random::new(1),
            moved: BTreeMap::new(),
            failures: 0,
        };
        simulation.add(&[("ds-0", "zone-1"), ("ds-1", "zone-2"), ("ds-2", "zone-3")]);
        let mut ids = 0..;
        for (name, count) in [("a", 64), ("b", 32), ("c", 3)] {
            simulation.configuration.namespaces.push(Namespace {
                name: name.to_owned(),
                anti_affinities: one_per_zone(),
                ..Default::default()
            });
            let mut namespace = NamespaceStatus::default();
            for id in ids.by_ref().take(count) {
                let ensemble = simulation.configuration.servers.clone();
                let shard = ShardMetadata {
                    status: ShardStatus::SteadyState.into(),
                    leader: ensemble[simulation.random.below(3)].clone().into(),
                    ensemble,
                    // Its moves copy nothing
                    ensemble_caught_up: true,
                    ..Default::default()
                };
                namespace.shards.insert(id, shard);
            }
            simulation
                .status
                .namespaces
                .insert(name.to_owned(), namespace);
        }
        simulation
    }

    /// Adds data servers to the configuration, each in a zone.
    fn add(&mut self, data_servers: &[(&str, &str)]) {
        for &(name, zone) in data_servers {
            self.configuration.servers.push(DataServerIdentity {
                name: Some(name.to_owned()),
                public: format!("{name}:9190"),
                internal: format!("{name}:8190"),
                ..Default::default()
            });
            let metadata = DataServerMetadata {
                labels: [("zone".to_owned(), zone.to_owned())].into(),
                ..Default::default()
            };
            let stored = DataServerStatus {
                metadata: metadata.clone().into(),
                ..Default::default()
            };
            self.configuration
                .server_metadata
                .insert(name.to_owned(), metadata);
            self.status.data_servers.insert(name.to_owned(), stored);
        }
    }

    /// Removes data servers from the configuration.
    fn remove(&mut self, names: &[&str]) {
        for name in names {
            self.configuration
                .servers
                .retain(|of| of.name.as_deref() != Some(name));
            self.configuration.server_metadata.remove(*name);
        }
    }

    /// Runs rounds until one has nothing to move, and checks that the cluster is then balanced: in each
    /// namespace, and in all of them, the leaders of two data servers differ by at most one, and so do the
    /// replicas of two data servers of a zone, which the anti-affinity keeps in their zone.
    fn settle(&mut self) {
        self.moved.clear();
        self.failures = 0;
        for _ in 0..1000 {
            let plan = plan(&ClusterStats::new(&self.status, &self.configuration));
            assert_eq!(plan.blocked, []);
            if plan.moves.is_empty() {
                return self.check_balanced();
            }
            for of in &plan.moves {
                self.make(of);
            }
        }
        panic!("the rounds don't settle");
    }

    /// Makes a move, or fails three in ten.
    fn make(&mut self, of: &Move) {
        let fails = self.random.below(10) < 3;
        self.failures += usize::from(fails);
        let namespace = self.status.namespaces.get_mut(&of.namespace).unwrap();
        let shard = namespace.shards.get_mut(&of.shard).unwrap();
        match &of.change {
            Change::ReplaceReplica { .. } if fails => {}
            Change::ReplaceReplica { from, to } => {
                let place = shard
                    .ensemble
                    .iter()
                    .position(|member| member == from)
                    .unwrap();
                shard.ensemble[place] = to.clone();
                if *shard.leader == *from {
                    shard.leader = shard.ensemble[0].clone().into();
                }
                *self.moved.entry(to.name.clone().unwrap()).or_default() += 1;
            }
            Change::TransferLeader { from, to } => {
                assert_eq!(*shard.leader, *from);
                assert!(shard.ensemble.contains(to));
                if !fails {
                    shard.leader = to.clone().into();
                } else if self.random.one_in(2) {
                    // The election chose another member, such as one further ahead
                    let others: Vec<_> = shard.ensemble.iter().filter(|of| *of != to).collect();
                    shard.leader = others[self.random.below(others.len())].clone().into();
                }
            }
            Change::Split => panic!("no shard is over its threshold"),
        }
        let zones = shard.ensemble.iter().map(|member| {
            let stored = &self.status.data_servers[member.name.as_ref().unwrap()];
            &stored.metadata.labels["zone"]
        });
        assert_eq!(
            BTreeSet::from_iter(zones).len(),
            3,
            "the members share a zone"
        );
        assert!(
            shard.ensemble.contains(&shard.leader),
            "the leader is a member"
        );
    }

    fn check_balanced(&self) {
        let namespaces = &self.status.namespaces;
        let each = namespaces
            .values()
            .map(|namespace| Vec::from_iter(namespace.shards.values()));
        let total = namespaces
            .values()
            .flat_map(|namespace| namespace.shards.values())
            .collect();
        for shards in each.chain([total]) {
            let mut leaders = Vec::new();
            let mut replicas: BTreeMap<_, Vec<_>> = BTreeMap::new();
            for server in &self.configuration.servers {
                let metadata = &self.configuration.server_metadata[server.name.as_ref().unwrap()];
                let led = shards
                    .iter()
                    .filter(|shard| *shard.leader == *server)
                    .count();
                let held = shards
                    .iter()
                    .filter(|shard| shard.ensemble.contains(server))
                    .count();
                leaders.push(led);
                replicas
                    .entry(&metadata.labels["zone"])
                    .or_default()
                    .push(held);
            }
            for counts in replicas.values().chain([&leaders]) {
                let spread = counts.iter().max().unwrap() - counts.iter().min().unwrap();
                assert!(spread <= 1, "uneven: {counts:?}");
            }
        }
    }

    /// How many replicas each data server has.
    fn held(&self) -> BTreeMap<String, usize> {
        let mut held = BTreeMap::new();
        for shard in self
            .status
            .namespaces
            .values()
            .flat_map(|of| of.shards.values())
        {
            for member in &shard.ensemble {
                *held.entry(member.name.clone().unwrap()).or_default() += 1;
            }
        }
        held
    }

    /// Checks that replicas moved onto these data servers only, as many as they have: none moved between
    /// the others, or twice.
    fn check_moved_only_to(&self, added: &[&str]) {
        let mut held = self.held();
        held.retain(|name, _| added.contains(&name.as_str()));
        assert_eq!(self.moved, held);
    }
}

/// The cluster grows from one data server in each of the three zones to three, then shrinks back, a zone at
/// a time and then a data server at a time, while three in ten of the moves fail. After each step, the
/// rounds balance the replicas and the leaders, and move replicas onto the new data servers, or off the
/// removed ones, only.
#[test]
fn test_scheduler_scales_zone_by_zone() {
    let mut simulation = Simulation::new();

    // The leaders start at random: only the leaders move
    simulation.settle();
    simulation.check_moved_only_to(&[]);

    // zone-1 grows to two data servers
    simulation.add(&[("ds-3", "zone-1")]);
    simulation.settle();
    simulation.check_moved_only_to(&["ds-3"]);
    assert!(simulation.failures > 0);

    // zone-2 and zone-3 grow to two data servers
    simulation.add(&[("ds-4", "zone-2"), ("ds-5", "zone-3")]);
    simulation.settle();
    simulation.check_moved_only_to(&["ds-4", "ds-5"]);

    // Every zone grows to three data servers
    simulation.add(&[("ds-6", "zone-1"), ("ds-7", "zone-2"), ("ds-8", "zone-3")]);
    simulation.settle();
    simulation.check_moved_only_to(&["ds-6", "ds-7", "ds-8"]);

    // Every zone shrinks back to two data servers at once, so that a shard can have two replicas to
    // drain, then to one, a data server at a time
    for removed in [
        &["ds-6", "ds-7", "ds-8"][..],
        &["ds-5"],
        &["ds-4"],
        &["ds-3"],
    ] {
        simulation.remove(removed);
        simulation.settle();
        assert!(
            removed
                .iter()
                .all(|name| !simulation.held().contains_key(*name))
        );
    }
}

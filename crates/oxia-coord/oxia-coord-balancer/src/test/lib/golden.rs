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

//! The plans of the clusters that Go planned, round by round (`TestPlannerPlanGolden`).

use oxia_proto::io::oxia::proto::v1::{DataServerIdentity, Namespace};
use serde::Deserialize;

use super::fixtures::{apply, cluster, describe, one_per_zone};
use crate::{ClusterStats, Obstacle, ShardStats, place, plan};

const GOLDEN: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../oxiad/coordinator/scheduler/planner/testdata/plan.golden"
));

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GoldenCluster {
    data_servers: Vec<GoldenDataServer>,
    namespaces: Vec<GoldenNamespace>,
    #[serde(default)]
    blocked: Vec<String>,
    rounds: Vec<Vec<String>>,
    ensembles: Vec<Option<Vec<String>>>,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
#[derive(Default)]
struct GoldenDataServer {
    name: String,
    zone: Option<String>,
    removed: bool,
    down: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GoldenNamespace {
    #[serde(default)]
    one_per_zone: bool,
    shards: Vec<GoldenShard>,
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct GoldenShard {
    ensemble: Vec<usize>,
    leader: Option<usize>,
    changing: bool,
    splitting: bool,
    unsplittable: bool,
    overshoot: f64,
}

fn stats_of(golden: &GoldenCluster) -> ClusterStats {
    let names: Vec<_> = golden
        .data_servers
        .iter()
        .map(|of| of.name.as_str())
        .collect();
    let mut stats = cluster(&names, &[]);
    for (data_server, golden) in stats.data_servers.iter_mut().zip(&golden.data_servers) {
        data_server.is_removed = golden.removed;
        data_server.is_down = golden.down;
        let zone = golden
            .zone
            .iter()
            .map(|zone| ("zone".to_owned(), zone.clone()));
        data_server.labels = zone.collect();
    }
    let mut ids = 0..;
    for (index, golden) in golden.namespaces.iter().enumerate() {
        let namespace = stats.namespaces.entry(format!("ns-{index}")).or_default();
        if golden.one_per_zone {
            namespace.anti_affinities = one_per_zone();
        }
        // The shards first: `zip` would drop an id at the end of the others
        for (shard, id) in golden.shards.iter().zip(ids.by_ref()) {
            let shard = ShardStats {
                ensemble: shard.ensemble.clone(),
                leader: shard.leader,
                is_changing: shard.changing,
                is_splitting: shard.splitting,
                is_splittable: !shard.unsplittable,
                overshoot: shard.overshoot,
                ..Default::default()
            };
            namespace.shards.insert(id, shard);
        }
    }
    stats
}

#[test]
fn test_planner_plan_golden() {
    let mut planned = 0;
    for line in GOLDEN.lines().filter(|line| line.starts_with('{')) {
        let golden: GoldenCluster = serde_json::from_str(line).unwrap();
        let mut stats = stats_of(&golden);

        for (ensemble, replicas) in golden.ensembles.iter().zip(1..) {
            let namespace = Namespace {
                name: "ns-0".to_owned(),
                replication_factor: replicas,
                anti_affinities: stats.namespaces["ns-0"].anti_affinities.clone(),
                ..Default::default()
            };
            let placed = place(&mut stats.clone(), &namespace, 1000, |_| true).ok();
            let names = |of: Vec<_>| of.into_iter().map(|of: DataServerIdentity| of.internal);
            assert_eq!(
                placed.map(|of| names(of).collect::<Vec<_>>()),
                *ensemble,
                "{line}"
            );
        }

        let blocked = plan(&stats).blocked.into_iter().map(|of| {
            let filter = match of.obstacle {
                Obstacle::NoDataServer => "no data server can take a replica",
                Obstacle::SingleReplica => "replicated",
                Obstacle::DataServerDown => "running",
                Obstacle::AntiAffinity => "anti-affinity",
            };
            format!("{} {} {} {filter}", of.namespace, of.shard, of.data_server)
        });
        assert_eq!(blocked.collect::<Vec<_>>(), golden.blocked, "{line}");

        for round in &golden.rounds {
            let moves = plan(&stats).moves;
            assert_eq!(describe(&moves), *round, "{line}");
            for of in &moves {
                apply(&mut stats, of);
            }
            planned += 1;
        }
        assert_eq!(plan(&stats).moves, [], "{line}");
    }
    assert!(
        planned > 500,
        "the file has the rounds of the clusters: {planned}"
    );
}

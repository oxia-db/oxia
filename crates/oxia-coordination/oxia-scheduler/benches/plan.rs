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

//! The time that a plan takes, on the clusters of Go's `BenchmarkPlannerPlan`:
//!
//! ```sh
//! cargo bench -p oxia-scheduler
//! ```

#![allow(clippy::print_stdout, reason = "it prints what it measures")]

use std::collections::BTreeMap;
use std::hint::black_box;
use std::time::{Duration, Instant};

use oxia_proto::io::oxia::proto::v1::AntiAffinity;
use oxia_scheduler::{ClusterStats, DataServerStats, NamespaceStats, ShardStats, plan};

fn main() {
    for (servers_per_zone, used, namespaces, shards) in [
        (3, 2, 1, 99),
        (17, 12, 1, 1_000),
        (17, 12, 1, 10_000),
        (17, 12, 1, 100_000),
        (17, 12, 10, 10_000),
        (17, 12, 100, 10_000),
    ] {
        let stats = zoned_cluster(servers_per_zone, used, namespaces, shards);
        let mut plans = 0;
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(1) {
            black_box(plan(black_box(&stats)));
            plans += 1;
        }
        println!(
            "{:3} servers, {namespaces:3} namespaces, {shards:6} shards: {:?} a plan, of {} moves",
            3 * servers_per_zone,
            start.elapsed() / plans,
            plan(&stats).moves.len(),
        );
    }
}

/// Three zones of data servers, and `shards` shards spread over the namespaces, each with an
/// anti-affinity on the zone: each shard has a replica in each zone, on one of its first `used` data
/// servers, and the one in the first zone leads it. The other data servers are empty, as if they just
/// joined.
fn zoned_cluster(per_zone: usize, used: usize, namespaces: usize, shards: usize) -> ClusterStats {
    let data_server = |index: usize| {
        let zone = index / per_zone;
        DataServerStats {
            name: format!("z{zone}-{:02}", index % per_zone),
            labels: BTreeMap::from([("zone".to_owned(), zone.to_string())]),
            ..Default::default()
        }
    };
    let namespace = |index: usize| {
        let anti_affinity = AntiAffinity {
            labels: vec!["zone".to_owned()],
            mode: "strict".to_owned(),
            ..Default::default()
        };
        let shards = (index..shards).step_by(namespaces).map(|id| {
            let ensemble: Vec<_> = (0..3).map(|zone| zone * per_zone + id % used).collect();
            let shard = ShardStats {
                leader: Some(ensemble[0]),
                ensemble,
                ..Default::default()
            };
            (id as i64, shard)
        });
        let namespace = NamespaceStats {
            anti_affinities: vec![anti_affinity],
            shards: shards.collect(),
            deleting_shards: 0,
        };
        (format!("ns-{index:03}"), namespace)
    };
    ClusterStats {
        data_servers: (0..3 * per_zone).map(data_server).collect(),
        namespaces: (0..namespaces).map(namespace).collect(),
    }
}

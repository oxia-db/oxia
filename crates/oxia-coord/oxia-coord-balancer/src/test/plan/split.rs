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

use super::*;
use crate::tests::fixtures::{add_shard, cluster, describe};

/// Shards 1 and 2 of namespace a, which could be split and are over their threshold as much.
fn stats() -> ClusterStats {
    let mut stats = cluster(&["n0", "n1", "n2"], &[]);
    for id in [1, 2] {
        let shard = add_shard(&mut stats, "a", id, &["n0", "n1"]);
        shard.leader = Some(0);
        shard.is_splittable = true;
        shard.overshoot = 2.5;
    }
    stats
}

fn split(stats: &ClusterStats) -> Vec<String> {
    describe(&Vec::from_iter(split_shard(stats)))
}

/// The shard 1 of the snapshot.
fn first(stats: &mut ClusterStats) -> &mut crate::ShardStats {
    stats
        .namespaces
        .get_mut("a")
        .unwrap()
        .shards
        .get_mut(&1)
        .unwrap()
}

#[test]
fn test_overshoot_improves_only_over_the_threshold() {
    let mut stats = stats();
    assert_eq!(split(&stats), ["split a 1"]);

    first(&mut stats).overshoot = 1.0;
    assert_eq!(split(&stats), ["split a 2"]);
}

/// The overshoots are compared in hundredths, rounded up.
#[test]
fn test_split_shard_takes_the_first_of_those_as_much_over() {
    let mut stats = stats();
    first(&mut stats).overshoot = 2.4951;
    assert_eq!(split(&stats), ["split a 1"]);

    first(&mut stats).leader = None;
    assert_eq!(split(&stats), ["split a 2"], "it has a leader");

    first(&mut stats).overshoot = 2.51;
    assert_eq!(split(&stats), ["split a 1"]);
}

#[test]
fn test_splittable_rejects_a_shard_that_cant_split() {
    let mut stats = stats();
    first(&mut stats).is_splittable = false;

    assert_eq!(split(&stats), ["split a 2"]);
}

#[test]
fn test_running_rejects_a_split_that_needs_a_data_server_down() {
    let mut stats = stats();
    stats.data_servers[2].is_down = true;
    assert_eq!(split(&stats), ["split a 1"]);

    stats.data_servers[1].is_down = true;
    assert!(split(&stats).is_empty());
}

#[test]
fn test_plan_allows_one_split_at_a_time() {
    let mut stats = stats();
    first(&mut stats).is_splitting = true;

    assert!(split(&stats).is_empty());
}

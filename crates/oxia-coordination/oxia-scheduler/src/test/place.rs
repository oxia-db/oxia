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
use crate::tests::fixtures::{add_shard, cluster, one_per_zone, set_zones};

fn namespace(replication_factor: u32) -> Namespace {
    Namespace {
        name: "a".to_owned(),
        replication_factor,
        ..Default::default()
    }
}

fn names(ensemble: &[DataServerIdentity]) -> Vec<&str> {
    ensemble
        .iter()
        .map(|member| member.internal.as_str())
        .collect()
}

#[test]
fn test_planner_place_picks_the_least_loaded() {
    let mut stats = cluster(&["n0", "n1", "n2", "n3"], &["r"]);
    // n0 has a replica of a, n1 one of b: a goes to n1 before n0
    add_shard(&mut stats, "a", 1, &["n0", "r"]);
    add_shard(&mut stats, "b", 2, &["n1", "r"]);

    let ensemble = place(&mut stats, &namespace(3), 3, |_| true).unwrap();

    assert_eq!(names(&ensemble), ["n2", "n3", "n1"]);
}

#[test]
fn test_planner_place_keeps_the_anti_affinities() {
    let mut stats = cluster(&["n0", "n1", "n2", "n3"], &[]);
    set_zones(&mut stats, &["z0", "z0", "z1", "z1"]);
    let mut namespace = namespace(2);
    namespace.anti_affinities = one_per_zone();

    let ensemble = place(&mut stats.clone(), &namespace, 1, |_| true).unwrap();
    assert_eq!(names(&ensemble), ["n0", "n2"]);

    namespace.replication_factor = 3;
    let before = stats.clone();
    let error = place(&mut stats, &namespace, 1, |_| true).unwrap_err();
    assert_eq!(
        error,
        SchedulerError::DataServersMissing {
            found: 2,
            needed: 3
        }
    );
    assert_eq!(stats, before);
}

#[test]
fn test_planner_place_only_picks_eligible() {
    let mut stats = cluster(&["n0", "n1", "n2"], &[]);

    let ensemble = place(&mut stats, &namespace(2), 1, |of| of.name != "n0").unwrap();

    assert_eq!(names(&ensemble), ["n1", "n2"]);
}

/// The shards of a new namespace are placed one after the other on the same snapshot.
#[test]
fn test_place_counts_the_shards_placed_before() {
    let mut stats = cluster(&["n0", "n1", "n2"], &[]);

    let first = place(&mut stats, &namespace(2), 1, |_| true).unwrap();
    let second = place(&mut stats, &namespace(2), 2, |_| true).unwrap();

    assert_eq!(names(&first), ["n0", "n1"]);
    assert_eq!(names(&second), ["n2", "n0"]);
    assert_eq!(stats.namespaces["a"].shards[&2].ensemble, [2, 0]);
}

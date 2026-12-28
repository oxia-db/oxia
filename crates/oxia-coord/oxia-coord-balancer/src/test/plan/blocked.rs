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

/// n0 to n2 in zones z0 to z2, n3 without a zone, and shard 1 of namespace a on n0 and n1.
fn stats() -> ClusterStats {
    let mut stats = cluster(&["n0", "n1", "n2", "n3"], &[]);
    set_zones(&mut stats, &["z0", "z1", "z2"]);
    add_shard(&mut stats, "a", 1, &["n0", "n1"]);
    stats
}

/// What keeps the replica of shard 1 on `from` from moving to `to`.
fn move_of(stats: &ClusterStats, from: usize, to: usize) -> Option<Obstacle> {
    obstacle(stats, stats.shards().next().unwrap(), from, to)
}

#[test]
fn test_replicated_rejects_a_single_replica() {
    let mut stats = stats();
    assert_eq!(move_of(&stats, 0, 2), None);

    add_shard(&mut stats, "a", 1, &["n0"]);

    assert_eq!(move_of(&stats, 0, 2), Some(Obstacle::SingleReplica));
}

#[test]
fn test_membership_needs_a_member_source_and_a_new_target() {
    assert_eq!(move_of(&stats(), 0, 1), Some(Obstacle::NoDataServer));
    assert_eq!(move_of(&stats(), 0, 0), Some(Obstacle::NoDataServer));
}

#[test]
fn test_running_rejects_an_op_that_needs_a_data_server_down() {
    let mut stats = stats();

    stats.data_servers[2].is_down = true;
    assert_eq!(
        move_of(&stats, 0, 2),
        Some(Obstacle::DataServerDown),
        "the target"
    );
    assert_eq!(move_of(&stats, 0, 3), None);

    stats.data_servers[1].is_down = true;
    assert_eq!(
        move_of(&stats, 0, 3),
        Some(Obstacle::DataServerDown),
        "another member"
    );
}

#[test]
fn test_running_drains_a_removed_data_server_down() {
    let mut stats = stats();
    stats.data_servers[0].is_down = true;
    assert_eq!(
        move_of(&stats, 0, 2),
        Some(Obstacle::DataServerDown),
        "it has to copy"
    );
    assert_eq!(move_of(&stats, 1, 2), Some(Obstacle::DataServerDown));

    stats.data_servers[0].is_removed = true;
    assert_eq!(move_of(&stats, 0, 2), None);
    assert_eq!(move_of(&stats, 1, 2), Some(Obstacle::DataServerDown));
}

#[test]
fn test_anti_affinity_rejects_a_shared_zone() {
    let mut stats = stats();
    stats.namespaces.get_mut("a").unwrap().anti_affinities = one_per_zone();
    assert_eq!(move_of(&stats, 0, 2), None);

    set_zones(&mut stats, &["z0", "z1", "z1"]);

    assert_eq!(move_of(&stats, 0, 2), Some(Obstacle::AntiAffinity));
    assert_eq!(
        move_of(&stats, 1, 2),
        None,
        "it replaces the member it shares a zone with"
    );
}

#[test]
fn test_blocked_reports_the_replicas_that_no_data_server_can_take() {
    let mut stats = cluster(&["n0", "n1"], &["r"]);
    add_shard(&mut stats, "single", 1, &["r"]);
    add_shard(&mut stats, "zones", 2, &["r", "n0"]);
    stats.namespaces.get_mut("zones").unwrap().anti_affinities = one_per_zone();
    add_shard(&mut stats, "frozen", 3, &["r", "n0"]).is_changing = true;
    add_shard(&mut stats, "free", 4, &["r", "n0"]);

    let expected = [
        ("single", 1, Obstacle::SingleReplica),
        ("zones", 2, Obstacle::AntiAffinity),
    ]
    .map(|(namespace, shard, obstacle)| Blocked {
        namespace: namespace.to_owned(),
        shard,
        data_server: "r".to_owned(),
        obstacle,
    });
    assert_eq!(blocked_replicas(&stats), expected);
}

#[test]
fn test_blocked_reports_a_replica_without_target() {
    let mut stats = cluster(&["n0"], &["r"]);
    add_shard(&mut stats, "a", 1, &["r", "n0"]);

    let blocked = blocked_replicas(&stats);

    assert_eq!(blocked.len(), 1);
    assert_eq!(blocked[0].obstacle, Obstacle::NoDataServer);
}

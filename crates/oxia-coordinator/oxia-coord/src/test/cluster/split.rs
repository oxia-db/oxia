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

use oxia_coord_metadata::Outcome;
use oxia_proto::io::oxia::proto::v1::{
    HashRange, NamespaceStatus, ShardAssignments, ShardMetadata, ShardStatus, SplitMetadata,
};
use oxia_proto::replication::{Feature, ShardStats};

use super::*;
use crate::cluster::tests::fixtures::{
    Fixture, Leader, config, eventually, names, namespace, settle, shard, status,
    with_configured_data_servers,
};

const PARENTS: [&str; 3] = ["p1", "p2", "p3"];
/// Those of the other shard. Every data server has one replica at most, so nothing moves.
const OTHERS: [&str; 3] = ["q1", "q2", "q3"];
/// The data servers without a shard, which the children go to: the names decide.
const FREE: [&str; 6] = ["c1", "c2", "c3", "c4", "c5", "c6"];

/// A shard of `ensemble` with the hashes from `min` to `max`.
fn ranged(ensemble: &[&str], min: u32, max: u32) -> ShardMetadata {
    let range = HashRange {
        min,
        max,
        ..Default::default()
    };
    ShardMetadata {
        int32_hash_range: range.into(),
        ..shard(ensemble)
    }
}

/// The cluster of a namespace with the shard 1, and the shard 2 after it, that a coordinator leads. The members of
/// a child have nothing before the split. The data servers of the configuration are stored as the reconciler stores
/// them, so that those without a shard have their controllers from the start too.
async fn lead(parent: ShardMetadata, others: &[(i64, ShardMetadata)]) -> (Fixture, Leader) {
    let shards = [(1, parent), (2, ranged(&OTHERS, 1001, u32::MAX))];
    let shards = [&shards, others].concat();

    let configuration = config(&servers(), &[namespace("ns", 2, 3)]);
    let status = with_configured_data_servers(status(&[("ns", &shards)]), &configuration);
    let fixture = Fixture::serving(&[PARENTS, OTHERS].concat(), configuration, status).await;
    for name in FREE {
        fixture.serve_with(name, -1, &ShardStats::default());
    }
    let leader = fixture.lead().await;
    (fixture, leader)
}

/// The shards that the clients see, which have to have every hash once.
fn check_assignments(assignments: &ShardAssignments) -> Vec<i64> {
    let mut shards: Vec<_> = assignments.namespaces["ns"].assignments.iter().collect();
    shards.sort_unstable_by_key(|shard| range(shard).0);
    let mut next = 0;
    for shard in &shards {
        let (min, max) = range(shard);
        assert_eq!(min, next, "{shards:?}");
        next = u64::from(max) + 1;
    }
    assert_eq!(next, 1 << 32, "{shards:?}");
    shards.iter().map(|shard| shard.shard).collect()
}

fn range(assignment: &oxia_proto::io::oxia::proto::v1::ShardAssignment) -> (u64, u32) {
    use oxia_proto::io::oxia::proto::v1::shard_assignment::ShardBoundaries;
    let Some(ShardBoundaries::Int32HashRange(range)) = &assignment.shard_boundaries else {
        panic!("{assignment:?}");
    };
    (range.min_hash_inclusive.into(), range.max_hash_inclusive)
}

/// The assignments that `p1` got have the parent, or both children, and end with `expected`.
async fn assert_published(fixture: &Fixture, expected: &[i64]) {
    settle().await;
    let updates = fixture.server("p1").assignments.take_updates();
    let shards: Vec<_> = updates.iter().map(check_assignments).collect();
    for shards in &shards {
        assert!(
            [&[1, 2][..], &[10, 11, 2]].contains(&&shards[..]),
            "{shards:?}"
        );
    }
    assert_eq!(shards.last().unwrap(), expected);
}

/// The whole of a split, whose children are elected by their own controllers, in the term after that of the
/// parent.
#[compio::test]
async fn test_runtime_split_publishes_consistent_assignments() {
    let (fixture, leader) = lead(ranged(&PARENTS, 0, 1000), &[]).await;
    eventually(|| leader.are_available(&servers())).await;
    let children = leader.split_shard("ns", 1, None).await.unwrap();
    assert_eq!((children.left, children.right), (10, 11));
    let status = fixture
        .wait_for(|status| {
            let shards = &status.namespaces["ns"].shards;
            let mut shards = shards.iter();
            shards.len() == 3 && shards.all(|(id, shard)| *id != 1 && shard.ensemble_caught_up)
        })
        .await;
    let shards = &status.namespaces["ns"].shards;
    for (id, ensemble, (min, max)) in [(10, &FREE[..3], (0, 500)), (11, &FREE[3..], (501, 1000))] {
        let child = &shards[&id];
        assert_eq!(names(&child.ensemble), ensemble);
        assert_eq!(child.status, ShardStatus::SteadyState);
        // The parent was elected in the term 2 as the coordinator started
        assert_eq!(child.term, 3);
        assert!(!child.split.is_set());
        let range = &child.int32_hash_range;
        assert_eq!((range.min, range.max), (min, max));
    }
    assert_eq!(leader.shard_ids(), [2, 10, 11]);
    assert_published(&fixture, &[10, 11, 2]).await;
    leader.close().await;
}

/// A split that is given up, here as one of its children is gone, leaves nothing: neither in the status, nor on
/// the data servers, where Go's leaves the copies.
#[compio::test]
async fn test_runtime_split_abort_publishes_consistent_assignments() {
    let split = |children: &[i64]| SplitMetadata {
        parent_shard_id: if children.is_empty() { 1 } else { 0 },
        child_shard_ids: children.to_vec(),
        split_point: 500,
        ..Default::default()
    };
    let parent = ShardMetadata {
        split: split(&[10, 11]).into(),
        ..ranged(&PARENTS, 0, 1000)
    };
    let child = ShardMetadata {
        split: split(&[]).into(),
        term: 0,
        leader: None.into(),
        ..ranged(&FREE[..3], 0, 500)
    };
    let (fixture, leader) = lead(parent, &[(10, child)]).await;
    let status = fixture
        .wait_for(|status| status.namespaces["ns"].shards.len() == 2)
        .await;
    assert!(!status.namespaces["ns"].shards[&1].split.is_set());
    for name in &FREE[..3] {
        let deletions = fixture.server(name).delete_shard.take_requests();
        assert_eq!(deletions.len(), 1, "{name}");
    }
    eventually(|| leader.shard_ids() == [1, 2]).await;
    assert_published(&fixture, &[1, 2]).await;
    leader.close().await;
}

/// The children go to data servers that support what the parent may have enabled, though others have fewer
/// shards.
#[compio::test]
async fn test_runtime_initiate_split_selects_children_supporting_parent_features() {
    let (fixture, leader) = lead(ranged(&PARENTS, 0, 1000), &[]).await;
    let new = [
        Feature::FEATURE_DB_CHECKSUM,
        Feature::FEATURE_ORDERED_WRITES,
    ];
    for name in PARENTS {
        fixture.server(name).set_features(&new);
    }
    for name in FREE {
        let old = &new[..usize::from(!["c1", "c3"].contains(&name)) + 1];
        fixture.server(name).set_features(old);
    }
    // They tell as the coordinator binds them again
    leader.close().await;
    let leader = fixture.lead().await;
    eventually(|| leader.are_available(&servers())).await;
    leader.split_shard("ns", 1, None).await.unwrap();
    let status = fixture
        .wait_for(|status| status.namespaces["ns"].shards.contains_key(&11))
        .await;
    for id in [10, 11] {
        for member in names(&status.namespaces["ns"].shards[&id].ensemble) {
            assert!(!["c1", "c3"].contains(&member), "{member}");
        }
    }
    leader.close().await;
}

/// Nothing changes, and no id is taken: Go's TestRuntimeInitiateSplitFailsWithoutChanges and
/// TestRuntimeNamespaceConfigForSplitDefaultsRemovedNamespace, whose split of a namespace that left the
/// configuration would have no replica.
#[compio::test]
async fn test_runtime_initiate_split_fails_without_changes() {
    let child = ShardMetadata {
        split: SplitMetadata::default().into(),
        ..ranged(&FREE[..3], 0, 0)
    };
    let (fixture, leader) = lead(ranged(&PARENTS, 0, 1000), &[(3, child)]).await;
    eventually(|| leader.are_available(&servers())).await;
    let created = leader
        .metadata
        .patch_namespace_status("ns", |_| Outcome::Changed(()));
    created.await.unwrap();
    let left = NamespaceStatus {
        shards: [(4, ranged(&FREE[3..], 0, u32::MAX))].into(),
        ..Default::default()
    };
    let created = leader.metadata.create_namespace_status("left", left);
    created.await.unwrap();
    settle().await;
    let before = fixture.status().await;
    for (namespace, id, split_point, expected) in [
        ("unknown", 1, None, "namespace \"unknown\" not found"),
        ("left", 4, None, "namespace \"left\" not found"),
        ("ns", 9, None, "shard 9 of namespace \"ns\" not found"),
        ("ns", 3, None, "shard 3 already has an active split"),
        (
            "ns",
            1,
            Some(1000),
            "split point 1000 is outside shard's hash range [0, 1000]",
        ),
    ] {
        let error = leader.split_shard(namespace, id, split_point).await;
        assert_eq!(error.unwrap_err().to_string(), expected);
    }
    // Neither while the configuration can't be read, nor without enough data servers
    fixture.faults.is_config_broken.set(true);
    fixture.edit(|_| {}).await;
    settle().await;
    let error = leader.split_shard("ns", 1, None).await.unwrap_err();
    assert!(error.to_string().contains("typo"), "{error}");
    fixture.faults.is_config_broken.set(false);
    fixture
        .edit(|config| config.namespaces[0].replication_factor = 20)
        .await;
    settle().await;
    let error = leader.split_shard("ns", 1, None).await.unwrap_err();
    assert!(
        matches!(error, CoordinatorError::PlacementFailed(_)),
        "{error}"
    );
    let after = fixture.status().await;
    assert_eq!(after.shard_id_generator, before.shard_id_generator);
    assert_eq!(after.namespaces["ns"], before.namespaces["ns"]);
    leader.close().await;
}

fn servers() -> Vec<&'static str> {
    [&PARENTS[..], &OTHERS, &FREE].concat()
}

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

use std::time::Duration;

use oxia_proto::io::oxia::proto::v1::{DataServerStatus, SplitMetadata};
use oxia_proto::replication::Feature;

use super::*;
use crate::shard::tests::fixtures::*;

const ENSEMBLE: [&str; 3] = ["s1", "s2", "s3"];

/// The change of `shard` from `from` to `to`, whose data servers support `features`.
fn check(
    shard: &ShardMetadata,
    from: &str,
    to: &str,
    features: impl Fn(&str) -> Option<Features>,
) -> Result<EnsembleChangeMetadata, CoordinatorError> {
    check_change(shard, from, &server(to), features)
}

fn no_features(_: &str) -> Option<Features> {
    Some(Features::new())
}

/// The features of a member, or of the data server that takes its place, aren't known.
#[test]
fn test_controller_validate_change_ensemble_features_rejects_missing_feature_info() {
    let shard = steady_shard(2, &ENSEMBLE);
    for supported in [vec![Feature::FEATURE_DB_CHECKSUM], Vec::new()] {
        for unknown in ["s1", "s3", "s4"] {
            let result = check(&shard, "s1", "s4", |server| {
                (server != unknown).then(|| features(&supported))
            });
            assert!(
                matches!(result, Err(CoordinatorError::ShardNotReady(_))),
                "{unknown}: {result:?}"
            );
        }
    }
}

#[test]
fn test_controller_validate_change_ensemble_features_rejects_invalid_action() {
    let shard = steady_shard(2, &ENSEMBLE);
    let missing = check(&shard, "s4", "s5", no_features);
    assert!(matches!(missing, Err(CoordinatorError::MemberMissing(name)) if name == "s4"));
    let duplicate = check(&shard, "s1", "s2", no_features);
    assert!(matches!(duplicate, Err(CoordinatorError::MemberExists(name)) if name == "s2"));
    // One that is a member twice, as in a status that was edited by hand
    let twice = check(
        &steady_shard(2, &["s1", "s1", "s2"]),
        "s1",
        "s4",
        no_features,
    );
    assert!(matches!(twice, Err(CoordinatorError::MemberMissing(name)) if name == "s1"));

    assert_eq!(
        check(&shard, "s1", "s4", no_features).unwrap(),
        change("s1", "s4")
    );
}

/// The ensembles of the parent and of the children of a split don't change until it ends, and a shard without a
/// leader gets one first.
#[test]
fn test_controller_validate_change_ensemble_features_rejects_split_shard() {
    let parent = SplitMetadata {
        child_shard_ids: vec![1, 2],
        ..Default::default()
    };
    for split in [parent, SplitMetadata::default()] {
        let shard = ShardMetadata {
            split: split.into(),
            ..steady_shard(2, &ENSEMBLE)
        };
        let result = check(&shard, "s3", "s4", no_features);
        assert!(
            matches!(result, Err(CoordinatorError::ShardNotReady(_))),
            "{result:?}"
        );
    }
    let result = check(&new_shard(&ENSEMBLE), "s3", "s4", no_features);
    assert!(
        matches!(result, Err(CoordinatorError::ShardNotReady(_))),
        "{result:?}"
    );
}

/// The data server that takes the place of a member supports less than what the members have in common.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_rejects_feature_support_regression() {
    let cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    for name in ENSEMBLE {
        cluster
            .owner
            .supports(name, &[Feature::FEATURE_DB_CHECKSUM]);
    }
    let controller = cluster.steady_controller().await;
    let error = controller.change_ensemble("s1", "s4").await.unwrap_err();
    assert!(
        matches!(&error, CoordinatorError::FeaturesUnsupported(f) if *f == [Feature::FEATURE_DB_CHECKSUM]),
        "{error}"
    );
    // It isn't known to the coordinator
    cluster.owner.lacks("s4");
    let error = controller.change_ensemble("s1", "s4").await.unwrap_err();
    assert!(
        matches!(error, CoordinatorError::ShardNotReady(_)),
        "{error}"
    );
    assert_eq!(cluster.shard().await, steady_shard(2, &ENSEMBLE));
    controller.close().await;
}

/// Another change is refused, without a new term, until the last one is finished: with two, a quorum could miss
/// an entry that only the member that left has.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_rejects_while_change_pending() {
    let pending = ShardMetadata {
        ensemble_change: change("s4", "s3").into(),
        ..steady_shard(2, &ENSEMBLE)
    };
    let cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    cluster.change(|shard| shard.clone_from(&pending)).await;
    let error = controller.change_ensemble("s2", "s5").await.unwrap_err();
    assert!(
        matches!(&error, CoordinatorError::ChangePending { from, to } if from == "s4" && to == "s3"),
        "{error}"
    );
    controller.close().await;
    assert_eq!(cluster.shard().await, pending);
    assert!(!cluster.is_fenced("s5"));
}

/// A data server that left takes no shard, as in a change that was planned before, nor does one that the
/// configuration doesn't have.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_rejects_left_data_server() {
    let cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    cluster
        .set_state("s4", DataServerState::DATA_SERVER_STATE_DRAINING)
        .await;
    let error = controller.change_ensemble("s2", "s4").await.unwrap_err();
    assert!(
        matches!(&error, CoordinatorError::DataServerLeft(name) if name == "s4"),
        "{error}"
    );
    let error = controller.change_ensemble("s2", "s9").await.unwrap_err();
    let missing = MetadataError::DataServerMissing("s9".to_owned());
    assert_eq!(error.to_string(), missing.to_string());
    controller.close().await;
    assert_eq!(cluster.shard().await, steady_shard(2, &ENSEMBLE));
}

/// A change isn't tried again if the status can't be read: its caller hears of it.
#[compio::test]
async fn test_controller_on_change_ensemble_returns_shard_status_load_error() {
    let cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    cluster.fail_loads(1).await;
    let error = controller.change_ensemble("s1", "s4").await.unwrap_err();
    assert!(error.to_string().contains("load failure"), "{error}");
    cluster.fail_loads(1).await;
    let error = controller.transfer_leader("s2").await.unwrap_err();
    assert!(error.to_string().contains("load failure"), "{error}");

    cluster
        .metadata
        .delete_shard_status(NAMESPACE, SHARD)
        .await
        .unwrap();
    let error = controller.change_ensemble("s1", "s4").await.unwrap_err();
    let missing = matches!(
        error,
        CoordinatorError::MetadataFailed(MetadataError::ShardMissing { id: SHARD, .. })
    );
    assert!(missing, "{error}");
    controller.close().await;
}

/// The members and s4 answer the fence of the next term. s1, or the first one of `ahead`, is ahead.
fn fence_all(cluster: &Cluster, heads: [i64; 4]) {
    for (i, offset) in heads.into_iter().enumerate() {
        let term = if offset < 0 { -1 } else { 2 };
        cluster.fences(&format!("s{}", i + 1), term, offset);
    }
}

/// Where a change of the ensemble fails, and what the shard is after the next election.
struct FailedChange {
    name: &'static str,
    /// Has the election of the change fail.
    fail: fn(&Cluster),
    /// Whether the change is stored by then, and stays pending.
    is_pending: bool,
    /// The term of the next election.
    term: i64,
}

/// A change of the ensemble that fails at any step isn't tried again, and the next election starts from what
/// is stored: the ensemble as it was, or, once the leader is stored, the new one with the change that is
/// pending, and with the member that leaves in the fence.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_fails_at_each_step() {
    let cases = [
        FailedChange {
            name: "the new term isn't stored",
            fail: |cluster| cluster.faults.stores.set(1),
            is_pending: false,
            term: 3,
        },
        FailedChange {
            name: "the new term is stored, and the answer is lost",
            fail: |cluster| {
                cluster.faults.stores.set(1);
                cluster.faults.is_applied.set(true);
            },
            is_pending: false,
            term: 4,
        },
        FailedChange {
            name: "no quorum",
            fail: |cluster| {
                for name in ENSEMBLE {
                    cluster.misses_fence(name);
                }
                cluster.fences("s4", -1, -1);
            },
            is_pending: false,
            term: 4,
        },
        FailedChange {
            name: "a feature that the new member doesn't support",
            fail: |cluster| {
                for name in ENSEMBLE {
                    cluster.owner.supports(name, &[]);
                }
                cluster.fences_with("s1", 2, 5, &[Feature::FEATURE_DB_CHECKSUM]);
                cluster.fences("s2", 2, 5);
                cluster.fences("s3", 2, 5);
                cluster.fences("s4", -1, -1);
            },
            is_pending: false,
            term: 4,
        },
        FailedChange {
            name: "the leader isn't stored",
            fail: |cluster| {
                fence_all(cluster, [5, 5, 5, -1]);
                cluster.faults.stores_before.set(1);
                cluster.faults.stores.set(1);
            },
            is_pending: false,
            term: 4,
        },
        FailedChange {
            name: "the leader is stored, and the answer is lost",
            fail: |cluster| {
                fence_all(cluster, [5, 4, 5, -1]);
                cluster.faults.stores_before.set(1);
                cluster.faults.stores.set(1);
                cluster.faults.is_applied.set(true);
            },
            is_pending: true,
            term: 4,
        },
        FailedChange {
            name: "BecomeLeader fails",
            fail: |cluster| {
                fence_all(cluster, [5, 4, 5, -1]);
                for name in ["s1", "s3"] {
                    cluster.get(name).become_leader.answer(Err(unreachable()));
                }
            },
            is_pending: true,
            term: 4,
        },
    ];
    for case in cases {
        let name = case.name;
        let mut cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
        cluster.periods.retry = Duration::from_millis(30);
        let controller = cluster.steady_controller().await;
        (case.fail)(&cluster);
        controller.change_ensemble("s2", "s4").await.unwrap_err();
        // Until the next election, no other change starts
        let error = controller.change_ensemble("s2", "s5").await.unwrap_err();
        assert!(
            matches!(error, CoordinatorError::ShardNotReady(_)),
            "{name}: {error}"
        );
        for name in ["s1", "s2", "s3", "s4"] {
            cluster.get(name).new_term.take_requests();
            cluster.get(name).become_leader.take_requests();
        }

        // s1 leads the next one: its log is the longest
        cluster.owner.supports("s1", &[]);
        fence_all(&cluster, [6, 4, 5, -1]);
        for name in ["s1", "s3"] {
            cluster.leads(name);
        }
        let shard = cluster.wait_for_leader("s1", case.term).await;
        cluster.expect_fence(&ENSEMBLE, case.term).await;
        assert_eq!(cluster.is_fenced("s4"), case.is_pending, "{name}");
        if case.is_pending {
            assert_eq!(names(&shard.ensemble), ["s1", "s3", "s4"], "{name}");
            assert_eq!(*shard.ensemble_change, change("s2", "s4"), "{name}");
        } else {
            assert_eq!(names(&shard.ensemble), ENSEMBLE, "{name}");
            assert!(!shard.ensemble_change.is_set(), "{name}");
        }
        assert!(shard.pending_delete_shard_nodes.is_empty(), "{name}");
        controller.close().await;
    }
}

/// Go's `TestControllerDispatchChangeEnsembleDoesNotFailIfRemoveFails`: the member that left is asked to delete
/// its copy, in each round, until it has.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_does_not_fail_if_remove_fails() {
    let mut cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    cluster.periods.periodic_tasks = Duration::from_millis(20);
    let controller = cluster.steady_controller().await;
    fence_all(&cluster, [1, 2, 1, -1]);
    cluster.leads("s2");
    controller.change_ensemble("s1", "s4").await.unwrap();
    cluster.expect_leader("s2", 3, &["s3", "s4"]).await;
    cluster.follows("s3", 3, 2);
    cluster.follows("s4", 3, 2);
    let shard = cluster.wait_for(|shard| shard.ensemble_caught_up).await;
    assert_eq!(names(&shard.ensemble), ["s2", "s3", "s4"]);
    assert!(!shard.ensemble_change.is_set());

    let deletions = &cluster.get("s1").delete_shard;
    deletions.answer(Err(unreachable()));
    deletions.expect(SHARD, 3).await;
    let shard = cluster.shard().await;
    assert_eq!(names(&shard.pending_delete_shard_nodes), ["s1"]);
    deletions.answer(Ok(Default::default()));
    deletions.expect(SHARD, 3).await;
    cluster
        .wait_for(|shard| shard.pending_delete_shard_nodes.is_empty())
        .await;
    controller.close().await;
}

/// With two replicas, the leader and the member that leaves are a quorum of the ensemble before the change: the
/// election still waits for the new member, or the leader would have no follower to commit with.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_waits_for_new_ensemble_quorum() {
    let cluster = Cluster::new(steady_shard(2, &["s1", "s2"])).await;
    let controller = cluster.steady_controller().await;
    // s1 has an entry that s2 never got
    cluster.fences("s1", 2, 1);
    cluster.fences("s2", 1, 0);
    cluster.leads("s1");
    let late = async {
        cluster.expect_fence(&["s1", "s2", "s3"], 3).await;
        oxia_rt::sleep(2 * cluster.periods.fence_grace).await;
        assert!(cluster.get("s1").become_leader.take_requests().is_empty());
        cluster.fences("s3", -1, -1);
        cluster.expect_leader("s1", 3, &["s3"]).await;
    };
    let (changed, ()) = futures_util::join!(controller.change_ensemble("s2", "s3"), late);
    changed.unwrap();
    let shard = cluster.wait_for_leader("s1", 3).await;
    assert_eq!(names(&shard.ensemble), ["s1", "s3"]);
    controller.close().await;
}

/// The member that leaves may be the only one that answers with a committed entry: s1 committed the entry 5 with
/// the ack of s2, and misses the fence. s2 leads, and not s3: the change is undone.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_keeps_entry_of_removed_follower() {
    let cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    cluster.misses_fence("s1");
    cluster.fences("s2", 2, 5);
    cluster.fences("s3", 2, 4);
    cluster.fences("s4", -1, -1);
    cluster.leads("s2");
    let error = controller.change_ensemble("s2", "s4").await.unwrap_err();
    assert!(
        matches!(&error, CoordinatorError::ChangeUndone(name) if name == "s2"),
        "{error}"
    );
    cluster.expect_leader("s2", 3, &["s3"]).await;
    let shard = cluster.wait_for_leader("s2", 3).await;
    assert_eq!(names(&shard.ensemble), ["s1", "s3", "s2"]);
    assert!(!shard.ensemble_change.is_set());
    assert_eq!(names(&shard.pending_delete_shard_nodes), ["s4"]);
    controller.close().await;
}

/// The same with the leader: s2 has the entry 5 too, and is slow to answer.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_keeps_entry_of_removed_leader() {
    let cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    cluster.fences("s1", 2, 5);
    cluster.fences("s3", 2, 4);
    cluster.fences("s4", -1, -1);
    cluster.leads("s1");
    let error = controller.change_ensemble("s1", "s4").await.unwrap_err();
    assert!(
        matches!(&error, CoordinatorError::ChangeUndone(name) if name == "s1"),
        "{error}"
    );
    cluster.expect_leader("s1", 3, &["s3"]).await;
    let shard = cluster.wait_for_leader("s1", 3).await;
    assert_eq!(names(&shard.ensemble), ["s2", "s3", "s1"]);
    assert!(!shard.ensemble_change.is_set());
    assert_eq!(names(&shard.pending_delete_shard_nodes), ["s4"]);
    controller.close().await;
}

/// The member that left stays in the fence until the others have caught up. s1 committed the entry 5 with the
/// ack of s2, which misses the fence of the change. s1 leads, and fails before s3 and s4 have caught up: s2
/// takes its place in the ensemble again, and leads.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_keeps_entry_of_retained_follower_after_leader_crash()
 {
    let cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    cluster.fences("s1", 2, 5);
    cluster.misses_fence("s2");
    cluster.fences("s3", 2, 4);
    cluster.fences("s4", -1, -1);
    cluster.leads("s1");
    controller.change_ensemble("s2", "s4").await.unwrap();
    cluster.expect_leader("s1", 3, &["s3", "s4"]).await;
    let shard = cluster.shard().await;
    assert_eq!(names(&shard.ensemble), ["s1", "s3", "s4"]);
    assert_eq!(*shard.ensemble_change, change("s2", "s4"));
    assert!(shard.pending_delete_shard_nodes.is_empty());

    cluster.misses_fence("s1");
    cluster.fences("s2", 2, 5);
    cluster.fences("s3", 2, 4);
    cluster.fences("s4", -1, -1);
    cluster.leads("s2");
    controller.data_server_failed("s1");
    cluster.expect_leader("s2", 4, &["s3"]).await;
    let shard = cluster.wait_for_leader("s2", 4).await;
    assert_eq!(names(&shard.ensemble), ["s1", "s3", "s2"]);
    assert!(!shard.ensemble_change.is_set());
    assert_eq!(names(&shard.pending_delete_shard_nodes), ["s4"]);
    controller.close().await;
}

/// A dead member doesn't hold up the change that replaces it: a majority of the ensemble has caught up, which is
/// enough. Until it has, a change is refused.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_replaces_dead_follower() {
    let cluster = Cluster::new(new_shard(&ENSEMBLE)).await;
    cluster.fences("s1", 1, 0);
    cluster.fences("s2", 1, -1);
    cluster.misses_fence("s3");
    cluster.leads("s1");
    let controller = cluster.controller();
    cluster.wait_for_leader("s1", 2).await;
    let error = controller.change_ensemble("s3", "s4").await.unwrap_err();
    assert!(
        matches!(error, CoordinatorError::ShardNotReady(_)),
        "{error}"
    );

    // s2 has caught up, and s3 never answers again
    cluster.follows("s2", 2, 0);
    cluster.get("s3").fail(unreachable());
    cluster.fences("s1", 2, 1);
    cluster.fences("s2", 2, 0);
    cluster.fences("s4", -1, -1);
    cluster.leads("s1");
    while let Err(error) = controller.change_ensemble("s3", "s4").await {
        assert!(
            matches!(error, CoordinatorError::ShardNotReady(_)),
            "{error}"
        );
        oxia_rt::sleep(Duration::from_millis(1)).await;
    }
    cluster.expect_leader("s1", 2, &["s2"]).await;
    cluster.expect_leader("s1", 3, &["s2", "s4"]).await;
    let shard = cluster.shard().await;
    assert_eq!(names(&shard.ensemble), ["s1", "s2", "s4"]);
    assert_eq!(*shard.ensemble_change, change("s3", "s4"));
    controller.close().await;
}

/// A leader that couldn't be told may lead all the same: the next election has the member that left in its
/// fence, and chooses among those that have its entries.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_keeps_entries_after_failed_become_leader() {
    let cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    fence_all(&cluster, [6, 5, 5, -1]);
    cluster.get("s1").become_leader.answer(Err(unreachable()));
    // s1 misses the next one: s3 ties with s2, and leads
    cluster.misses_fence("s1");
    cluster.fences("s2", 2, 5);
    cluster.fences("s3", 2, 5);
    cluster.fences("s4", -1, -1);
    cluster.leads("s3");
    let error = controller.change_ensemble("s2", "s4").await.unwrap_err();
    assert!(error.to_string().contains("unreachable"), "{error}");
    cluster.expect_leader("s1", 3, &["s3", "s4"]).await;
    cluster.expect_leader("s3", 4, &["s4"]).await;
    let shard = cluster.wait_for_leader("s3", 4).await;
    assert_eq!(names(&shard.ensemble), ["s1", "s3", "s4"]);
    assert_eq!(*shard.ensemble_change, change("s2", "s4"));
    controller.close().await;
}

/// The change is finished once a majority of the ensemble has caught up, and the next one starts then.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_finishes_caught_up_change() {
    let cluster = Cluster::new(steady_shard(2, &["s1", "s2"])).await;
    let controller = cluster.steady_controller().await;
    cluster.fences("s1", 1, 0);
    cluster.fences("s2", 1, 0);
    cluster.fences("s3", -1, -1);
    cluster.leads("s1");
    controller.change_ensemble("s2", "s3").await.unwrap();
    assert_eq!(*cluster.shard().await.ensemble_change, change("s2", "s3"));
    cluster.expect_fence(&["s2"], 3).await;
    cluster.follows("s3", 3, 0);
    cluster
        .wait_for(|shard| !shard.ensemble_change.is_set())
        .await;

    cluster.fences("s1", 1, 0);
    cluster.fences("s3", 1, 0);
    cluster.fences("s4", -1, -1);
    cluster.leads("s1");
    controller.change_ensemble("s3", "s4").await.unwrap();
    let shard = cluster.shard().await;
    assert_eq!(shard.term, 4);
    assert_eq!(names(&shard.ensemble), ["s1", "s4"]);
    assert_eq!(*shard.ensemble_change, change("s3", "s4"));
    assert_eq!(names(&shard.pending_delete_shard_nodes), ["s2"]);
    assert!(!cluster.is_fenced("s2"));
    controller.close().await;
}

/// A split of the shard starts after a change of its ensemble was checked, and before its term is stored: the
/// change fails, and leaves the shard as it was. Once the split is given up, the ensemble can change again.
#[compio::test]
async fn test_controller_dispatch_change_ensemble_stops_when_split_starts() {
    let cluster = Cluster::new(steady_shard(5, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    // The change that comes while a store is under way is made on what the store has
    cluster.faults.hold_stores();
    let split = |shard: &mut ShardMetadata| {
        shard.split.get_or_insert_default().child_shard_ids = vec![6, 7];
    };
    let released = async {
        oxia_rt::sleep(Duration::from_millis(5)).await;
        cluster.faults.release_stores();
    };
    let ((), changed, ()) = futures_util::join!(
        cluster.change(split),
        controller.change_ensemble("s3", "s4"),
        released
    );
    let error = changed.unwrap_err();
    assert!(
        matches!(error, CoordinatorError::ShardNotElectable(_)),
        "{error}"
    );
    let mut expected = steady_shard(5, &ENSEMBLE);
    split(&mut expected);
    assert_eq!(cluster.shard().await, expected);
    assert!(
        ["s1", "s2", "s3", "s4"]
            .iter()
            .all(|name| !cluster.is_fenced(name))
    );

    cluster.change(|shard| shard.split = None.into()).await;
    fence_all(&cluster, [10, 9, 9, -1]);
    cluster.leads("s1");
    controller.change_ensemble("s3", "s4").await.unwrap();
    let shard = cluster.shard().await;
    assert_eq!(shard.term, 6);
    assert_eq!(names(&shard.ensemble), ["s1", "s2", "s4"]);
    controller.close().await;
}

/// The caller of a change goes away: the election goes on to its end.
#[compio::test]
async fn test_controller_change_ensemble_goes_on_without_its_caller() {
    let cluster = Cluster::new(steady_shard(2, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    let changed = controller.change_ensemble("s2", "s4");
    let changed = oxia_rt::timeout(Duration::from_millis(5), changed).await;
    assert!(changed.is_err());
    fence_all(&cluster, [5, 4, 4, -1]);
    cluster.leads("s1");
    let shard = cluster.wait_for_leader("s1", 3).await;
    assert_eq!(names(&shard.ensemble), ["s1", "s3", "s4"]);
    controller.close().await;
}

/// The election chooses the member that is to lead if that one has every committed entry, over the leader that
/// it replaces.
#[compio::test]
async fn test_controller_leader_transfer_elects_the_preferred_leader() {
    let cluster = Cluster::new(steady_shard(1, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    for name in ENSEMBLE {
        cluster.fences(name, 1, 0);
    }
    cluster.leads("s2");
    controller.transfer_leader("s2").await.unwrap();
    cluster.wait_for_leader("s2", 2).await;

    // It leads already
    controller.transfer_leader("s2").await.unwrap();
    let error = controller.transfer_leader("s4").await.unwrap_err();
    assert!(
        matches!(&error, CoordinatorError::MemberMissing(name) if name == "s4"),
        "{error}"
    );
    assert_eq!(cluster.shard().await.term, 2);

    // s3 is behind
    cluster.fences("s1", 2, 1);
    cluster.fences("s2", 2, 0);
    cluster.fences("s3", 2, 0);
    cluster.leads("s1");
    let error = controller.transfer_leader("s3").await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "the election chose \"s1\" over \"s3\", which lacks entries"
    );
    cluster.wait_for_leader("s1", 3).await;
    controller.close().await;
}

#[test]
fn test_match_data_server_matches_by_name() {
    let moved = DataServerIdentity {
        public: "s1-new:9091".to_owned(),
        internal: "s1-new:8191".to_owned(),
        ..server("s1")
    };
    assert!(is_same(&server("s1"), &moved));
    assert!(!is_same(&server("s1"), &server("s2")));
}

#[test]
fn test_is_removed() {
    let states = [
        (DataServerState::DATA_SERVER_STATE_RUNNING, false),
        (DataServerState::DATA_SERVER_STATE_DRAINING, true),
        (DataServerState::DATA_SERVER_STATE_DRAINED, true),
    ];
    for (state, expected) in states {
        let data_server = DataServerStatus {
            state: state.into(),
            ..Default::default()
        };
        let status = ClusterStatus {
            data_servers: [("s1".to_owned(), data_server)].into(),
            ..Default::default()
        };
        assert_eq!(has_left(&status, "s1"), expected, "{state:?}");
        assert!(!has_left(&status, "s2"));
    }
}

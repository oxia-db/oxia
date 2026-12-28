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

use oxia_coord_metadata::Document;
use oxia_coord_metadata::error::MetadataError;
use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::{ClusterStatus, EnsembleChangeMetadata};
use oxia_proto::replication::ServingStatus;

use super::*;
use crate::shard::split::tests::fixtures::*;
use crate::shard::tests::fixtures::*;

const PHASES: [SplitPhase; 4] = [
    SplitPhase::Bootstrap,
    SplitPhase::CatchUp,
    SplitPhase::Cutover,
    SplitPhase::Finalize,
];

/// The parent, before a split.
fn parent() -> ShardMetadata {
    ShardMetadata {
        int32_hash_range: hash_range(0, 1000).into(),
        ..steady_shard(TERM, &PARENT)
    }
}

/// The cluster that has [`parent`], with its controller. The next shard has the id [`LEFT`].
async fn steady() -> (Cluster, Rc<TestController>) {
    let cluster = Cluster::new(parent()).await;
    cluster.metadata.allocate_shard_ids(6).await.unwrap();
    let controller = cluster.steady_controller().await;
    (cluster, controller)
}

fn ensembles() -> [Vec<DataServerIdentity>; 2] {
    [servers(&LEFT_MEMBERS), servers(&RIGHT_MEMBERS)]
}

#[compio::test]
async fn test_split_controller_full_lifecycle() {
    let (cluster, controller) = steady().await;
    cluster.serves_split_from(SplitPhase::Bootstrap);
    let children = controller.split(None, ensembles()).await.unwrap();
    assert_eq!(
        children,
        SplitChildren {
            left: LEFT,
            right: RIGHT
        }
    );
    cluster.wait_for_completion().await;
    // The clients could write until the freeze, and nobody was elected meanwhile
    assert!(cluster.owner.elected.borrow().is_empty());
    assert_eq!(cluster.calls_of("s1", "NewTerm"), ["shard=5 term=6"]);
    assert_eq!(cluster.calls_of("s1", "FreezeShard"), ["shard=5 term=5"]);
    controller.close().await;
}

/// The documents of a split that has just started: those of Go's InitiateSplit.
#[compio::test]
async fn test_a_split_is_stored_whole() {
    let (cluster, controller, expected) = idle_in(SplitPhase::Bootstrap).await;
    for id in [LEFT, RIGHT] {
        let deleted = cluster.metadata.delete_shard_status(NAMESPACE, id);
        deleted.await.unwrap();
    }
    cluster.change(|shard| *shard = parent()).await;
    let ids = SplitChildren {
        left: LEFT,
        right: RIGHT,
    };
    let stored = controller.store_split(None, ids, ensembles());
    stored.await.unwrap();
    assert_eq!(cluster.split().await, expected);
    controller.close().await;
}

#[compio::test]
async fn test_runtime_initiate_split_uses_given_split_point() {
    let (cluster, controller) = steady().await;
    controller.split(Some(999), ensembles()).await.unwrap();
    controller.close().await;
    let split = cluster.split().await;
    assert_eq!(split.parent.split.split_point, 999);
    let ranges = split.children.iter().map(|(_, c)| &*c.int32_hash_range);
    assert!(ranges.eq([&hash_range(0, 999), &hash_range(1000, 1000)]));
}

/// Go's TestRuntimeInitiateSplitFailsWithoutChanges, for what the controller checks: nothing is stored, not even
/// the ids.
#[compio::test]
async fn test_validate_split_parent_rejects_unsplittable_shards() {
    type Case = (fn(&mut ShardMetadata), Option<u32>, &'static str);
    let cases: [Case; 9] = [
        (
            |shard| shard.status = ShardStatus::Election.into(),
            None,
            "shard 5 is not in steady state",
        ),
        (
            |shard| shard.split.get_or_insert_default().child_shard_ids = vec![3, 4],
            None,
            "shard 5 already has an active split",
        ),
        (
            |shard| shard.pending_delete_shard_nodes = servers(&["s4"]),
            None,
            "shard 5 has pending ensemble changes",
        ),
        (
            |shard| shard.ensemble_change = EnsembleChangeMetadata::default().into(),
            None,
            "shard 5 has pending ensemble changes",
        ),
        (
            |shard| shard.int32_hash_range = hash_range(7, 7).into(),
            None,
            "shard 5 hash range is too small to split",
        ),
        (
            |_| {},
            Some(1000),
            "split point 1000 is outside shard's hash range [0, 1000]",
        ),
        (
            |shard| shard.int32_hash_range = hash_range(10, 20).into(),
            Some(9),
            "split point 9 is outside shard's hash range [10, 20]",
        ),
        (
            |shard| shard.int32_hash_range = hash_range(7, 8).into(),
            Some(8),
            "split point 8 is outside shard's hash range [7, 8]",
        ),
        (
            |shard| shard.status = ShardStatus::Deleting.into(),
            None,
            "shard 5 is not in steady state",
        ),
    ];
    for (change, split_point, expected) in cases {
        let (cluster, controller) = steady().await;
        cluster.change(change).await;
        let before = cluster.metadata.status().await.unwrap();
        let error = controller.split(split_point, ensembles()).await;
        assert_eq!(error.unwrap_err().to_string(), expected);
        assert_eq!(cluster.metadata.status().await.unwrap(), before);
        controller.close().await;
    }
    // The smallest one that can be split, in its middle, and a whole one
    for (range, middle) in [
        (hash_range(7, 8), 7),
        (hash_range(0, u32::MAX), 0x7fff_ffff),
    ] {
        let (cluster, controller) = steady().await;
        cluster
            .change(|shard| shard.int32_hash_range = range.into())
            .await;
        controller.split(None, ensembles()).await.unwrap();
        assert_eq!(cluster.split().await.parent.split.split_point, middle);
        controller.close().await;
    }
}

/// The election of the parent fails, or its shard is gone: it has no leader to split.
#[compio::test]
async fn test_runtime_initiate_split_fails_if_parent_election_starts() {
    let (cluster, controller) = steady().await;
    for name in PARENT {
        cluster.get(name).fail(unreachable());
    }
    controller.data_server_failed("s1");
    let error = controller.split(None, ensembles()).await.unwrap_err();
    assert!(
        matches!(error, CtlError::ShardNotSplittable { .. }),
        "{error}"
    );
    assert!(!cluster.shard().await.split.is_set());
    controller.close().await;
    let error = controller.split(None, ensembles()).await.unwrap_err();
    assert!(matches!(error, CtlError::ShardClosed), "{error}");

    let cluster = Cluster::with_shards([]).await;
    let controller = cluster.controller();
    let error = controller.split(None, ensembles()).await.unwrap_err();
    assert!(
        matches!(
            error,
            CtlError::MetadataFailed(MetadataError::ShardMissing { .. })
        ),
        "{error}"
    );
    controller.close().await;
}

/// The ids, or the split, can't be stored. If the split was all the same, the controller goes on with it.
#[compio::test]
async fn test_a_split_whose_store_fails() {
    for (stores_before, is_applied) in [(0, false), (1, false), (1, true)] {
        let (cluster, controller) = steady().await;
        cluster.serves_split_from(SplitPhase::Bootstrap);
        cluster.faults.stores_before.set(stores_before);
        cluster.faults.stores.set(1);
        cluster.faults.is_applied.set(is_applied);
        let error = controller.split(None, ensembles()).await.unwrap_err();
        assert!(matches!(error, CtlError::MetadataFailed(_)), "{error}");
        if is_applied {
            cluster.wait_for_completion().await;
        } else {
            settled(&controller).await;
            assert_eq!(cluster.shard().await, parent());
        }
        controller.close().await;
    }
}

/// A coordinator takes over in the middle of the split, in any phase. If a bootstrap has begun, it elects the
/// parent first: the coordinator before it may still be emptying members, which refuse it from then on. Go's
/// TestSplitController_ResumeFromBootstrap, TestSplitController_ResumeFromCatchUp,
/// TestSplitController_ResumeFromFinalize and TestRuntimeRestartInProgressSplitsResumesPastPointOfNoReturn.
#[compio::test]
async fn test_split_controller_resumes_from_each_phase() {
    for (phase, has_begun, bootstrap_terms) in [
        (SplitPhase::Bootstrap, false, &[TERM][..]),
        (SplitPhase::Bootstrap, true, &[TERM + 1]),
        (SplitPhase::CatchUp, true, &[]),
        (SplitPhase::Cutover, true, &[]),
        (SplitPhase::Finalize, true, &[]),
    ] {
        let mut split = split_in(phase);
        for (_, child) in &mut split.children {
            child.term = if has_begun { TERM } else { child.term };
        }
        let cluster = cluster_of(&split).await;
        cluster.serves_parent();
        if bootstrap_terms == [TERM + 1] {
            cluster.elects_parent();
        }
        cluster.serves_split_from(phase);
        let controller = cluster.controller();
        cluster.wait_for_completion().await;
        let expected = bootstrap_terms
            .iter()
            .map(|term| format!("shard=6 term={term}"));
        assert!(
            cluster.calls_of("l1", "NewTerm").into_iter().eq(expected),
            "{phase:?}"
        );
        // The last term of the parent is that of the point of no return, and nobody leads in it
        let last = bootstrap_terms.last().unwrap_or(&TERM) + 1;
        let fenced = cluster.calls_of("s1", "NewTerm");
        assert_eq!(fenced.last(), Some(&format!("shard=5 term={last}")));
        controller.close().await;
    }
}

/// The parent elected before the coordinator left: the members have to observe its new leader. Go's
/// TestSplitController_ParentTermChangeDuringCatchUp, TestSplitController_ParentTermChangeFromFirstTerm and
/// TestSplitController_ParentElectionBeforeCutover.
#[compio::test]
async fn test_split_controller_parent_election_before_cutover() {
    for (phase, before) in [
        (SplitPhase::CatchUp, TERM - 1),
        (SplitPhase::Cutover, TERM - 1),
        // The first term of a shard, which is as one that nobody set
        (SplitPhase::CatchUp, 0),
    ] {
        let mut split = split_in(phase);
        split
            .parent
            .split
            .get_or_insert_default()
            .parent_term_at_bootstrap = before;
        for (_, child) in &mut split.children {
            child.term = before;
        }
        let cluster = cluster_of(&split).await;
        cluster.serves_parent();
        cluster.serves_split_from(SplitPhase::Bootstrap);
        let controller = cluster.controller();
        cluster.wait_for_completion().await;
        assert_eq!(cluster.calls_of("l1", "NewTerm"), ["shard=6 term=5"]);
        assert_eq!(cluster.calls_of("s1", "AddFollower").len(), 6);
        controller.close().await;
    }
}

/// The parent elects while the split runs, as its leader fails, and the split goes on from its new term.
#[compio::test]
async fn test_an_election_of_the_parent_starts_the_split_over() {
    let mut cluster = cluster_of(&split_in(SplitPhase::CatchUp)).await;
    // The round that asks for the entries of the last leader has to end first
    cluster.periods.split_round = Duration::from_millis(50);
    cluster.serves_parent();
    let controller = cluster.controller();
    // The children don't catch up with this one
    cluster.answers_status("s1", TERM, ServingStatus::LEADER, 105);
    eventually(|| !cluster.get("l1").calls().is_empty()).await;
    cluster.misses_fence("s1");
    cluster.fences("s2", TERM, 104);
    cluster.fences("s3", TERM, 105);
    cluster.leads("s3");
    cluster.serves_split_from(SplitPhase::Bootstrap);
    // s1 joins the new term later, as a follower
    cluster.takes_observers("s3", 1);
    // Some went to the round of the last term
    cluster.apply(&CHILDREN, 107);
    controller.data_server_failed("s1");
    cluster.wait_for_leader("s3", TERM + 1).await;
    cluster.wait_for_completion().await;
    assert_eq!(cluster.calls_of("l1", "NewTerm"), ["shard=6 term=6"]);
    assert_eq!(cluster.calls_of("s3", "AddFollower").len(), 7);
    controller.close().await;
}

/// A split that doesn't get past the point of no return in time is given up, and the parent goes on, in a new
/// term if the split has begun: Go's TestSplitController_TimeoutDuringBootstrap,
/// TestSplitController_TimeoutDuringCatchUp and TestSplitController_ChildLeaderDiesTimesOutAndAborts.
#[compio::test]
async fn test_split_controller_times_out_and_aborts() {
    for phase in [
        SplitPhase::Bootstrap,
        SplitPhase::CatchUp,
        SplitPhase::Cutover,
    ] {
        let mut cluster = cluster_of(&split_in(phase)).await;
        cluster.periods.split = Duration::from_millis(100);
        cluster.periods.split_round = Duration::from_millis(20);
        cluster.serves_parent();
        // The leader dies, and that of each child with it
        cluster.get("l1").fail(unreachable());
        cluster.get("r1").fail(unreachable());
        cluster.answers_status("s1", TERM, ServingStatus::LEADER, 105);
        for _ in 0..20 {
            cluster.elects_parent();
        }
        let controller = cluster.controller();
        let parent = cluster.wait_for_abort().await;
        assert!(parent.term > TERM, "{phase:?}");
        assert!(parent.leader.is_set());
        settled(&controller).await;
        assert!(cluster.owner.deleted.borrow().is_empty());
        controller.close().await;
    }
}

/// Past the point of no return, the split is never given up.
#[compio::test]
async fn test_split_controller_finalize_outlives_split_timeout() {
    let mut cluster = cluster_of(&split_in(SplitPhase::Finalize)).await;
    cluster.periods.split = Duration::ZERO;
    for name in PARENT {
        cluster.misses_fence(name);
    }
    cluster.serves_split_from(SplitPhase::Finalize);
    let controller = cluster.controller();
    cluster.wait_for_completion().await;
    controller.close().await;
}

/// The last store of a split is applied, though it seems to fail: the parent is deleted, and the owner hears of
/// the children (oxia#2360).
#[compio::test]
async fn test_runtime_split_completes_applied_last_write() {
    let cluster = cluster_of(&split_in(SplitPhase::Finalize)).await;
    cluster.faults.stores.set(1);
    cluster.faults.is_applied.set(true);
    cluster.serves_split_from(SplitPhase::Finalize);
    let controller = cluster.controller();
    cluster.wait_for_completion().await;
    controller.close().await;
}

/// The same for a split that is given up, as one of its children is gone: Go's
/// TestSplitControllerRunStopsWhenChildIsRemoved, which only stops.
#[compio::test]
async fn test_a_split_without_one_of_its_children_is_given_up() {
    let mut split = split_in(SplitPhase::Bootstrap);
    split.children.remove(0);
    let cluster = cluster_of(&split).await;
    cluster.serves_parent();
    let controller = cluster.controller();

    let parent = cluster.wait_for_abort().await;
    // Nothing had begun: the parent goes on as it was
    assert_eq!(parent.term, TERM);
    controller.close().await;
    assert_eq!(
        cluster.find(RIGHT).await.unwrap().status,
        ShardStatus::Deleting
    );
}

/// Another coordinator ended the split: nothing is left to do.
#[compio::test]
async fn test_split_controller_run_stops_when_split_is_removed() {
    let (cluster, controller, _) = idle_in(SplitPhase::CatchUp).await;
    cluster.change(|parent| parent.split = None.into()).await;
    let deadline = Instant::now();
    assert!(!controller.take_step(deadline).await.unwrap());
    assert_eq!(cluster.owner.ended.borrow().len(), 1);
    assert!(cluster.owner.deleted.borrow().is_empty());
    let deleted = cluster.metadata.delete_shard_status(NAMESPACE, SHARD);
    deleted.await.unwrap();
    assert!(!controller.take_step(deadline).await.unwrap());
    assert_eq!(cluster.owner.ended.borrow().len(), 1);
    controller.close().await;
}

/// The status can't be read: the split waits, and isn't taken for one that has ended. Go's
/// TestSplitController_FinalizeReturnsShardStatusLoadError, TestSplitControllerDriveStateMachineReturnsShardStatusLoadError
/// and TestSplitController_RetriesFailedStatusWrite.
#[compio::test]
async fn test_split_controller_retries_failed_status_write() {
    let (cluster, controller, _) = idle_in(SplitPhase::Finalize).await;
    cluster.fail_loads(1).await;
    let error = controller.take_step(Instant::now()).await.unwrap_err();
    assert!(error.to_string().contains("load failure"), "{error}");
    assert!(cluster.owner.ended.borrow().is_empty());

    // The first store of each of the last two steps fails
    cluster.faults.stores.set(2);
    for _ in 0..3 {
        cluster.serves_split_from(SplitPhase::Finalize);
    }
    let mut turn = controller.turn().await.unwrap();
    controller.start_split(&mut turn);
    drop(turn);
    cluster.wait_for_completion().await;
    controller.close().await;
}

/// The controller closes in any phase: the split stays as it is stored, for the next coordinator. Go's
/// TestSplitControllerRunKeepsSplitWhenClosedBeforeLoadingIt and TestSplitControllerRunCutoverStopsWhenClosed,
/// whose controller gives up the split as it closes.
#[compio::test]
async fn test_a_close_leaves_the_split_as_it_is() {
    for phase in PHASES {
        let split = split_in(phase);
        let cluster = cluster_of(&split).await;
        cluster.serves_parent();
        let controller = cluster.controller();
        // What the step waits for last: in the cutover, it has the turn
        let asked = match phase {
            SplitPhase::Bootstrap => "l1",
            SplitPhase::CatchUp | SplitPhase::Finalize => "s1",
            _ => "r1",
        };
        eventually(|| cluster.get(asked).calls().len() > usize::from(phase == SplitPhase::CatchUp))
            .await;
        let close = oxia_rt::timeout(Duration::from_secs(2), controller.close());
        close.await.expect("the close waits for a step");
        let stored = cluster.split().await;
        assert_eq!(stored.parent.split.phase, split.parent.split.phase);
        assert!(cluster.owner.ended.borrow().is_empty());
        assert!(cluster.owner.deleted.borrow().is_empty());
        if phase != SplitPhase::Bootstrap {
            assert_eq!(stored, split);
        }
    }
}

/// The namespace is deleted in any phase: the parent goes first, with its streams, then the children, each in the
/// term that its members were fenced in (oxia#2359).
#[compio::test]
async fn test_runtime_delete_namespace_during_split_deletes_children() {
    for phase in PHASES {
        let cluster = cluster_of(&split_in(phase)).await;

        cluster.serves_parent();
        let controller = cluster.controller();
        let asked = match phase {
            SplitPhase::Bootstrap => "l1",
            SplitPhase::CatchUp | SplitPhase::Finalize => "s1",
            _ => "r1",
        };
        eventually(|| cluster.get(asked).calls().len() > usize::from(phase == SplitPhase::CatchUp))
            .await;
        let deleted = cluster.metadata.delete_namespace_status(NAMESPACE);
        deleted.await.unwrap();
        controller.delete();
        // In the cutover, the deletion has its turn once the step ends, which stores nothing
        cluster.freezes("s1", 107);
        cluster.apply(&CHILDREN, 107);
        for name in PARENT.into_iter().chain(CHILDREN) {
            for _ in 0..3 {
                cluster
                    .get(name)
                    .delete_shard
                    .answer(Ok(Default::default()));
            }
        }
        eventually(|| *cluster.owner.deleted.borrow() == [SHARD]).await;
        assert!(cluster.owner.ended.borrow().is_empty());
        let status = cluster.metadata.status().await.unwrap();
        assert!(status.namespaces.is_empty(), "{phase:?}");
        for (id, members) in [(LEFT, LEFT_MEMBERS), (RIGHT, RIGHT_MEMBERS)] {
            let expected = format!("DeleteShard shard={id} term={TERM}");
            for name in members {
                assert_eq!(
                    cluster.get(name).calls().last(),
                    Some(&expected),
                    "{phase:?}"
                );
            }
        }
        assert_eq!(cluster.calls_of("s1", "DeleteShard").len(), 1);
        controller.close().await;
    }
}

/// A deletion is asked for while the cutover has the turn. It comes next, whatever the cutover does.
#[compio::test]
async fn test_a_deletion_waits_for_the_cutover() {
    let (cluster, controller, split) =
        idle_with_round(SplitPhase::Cutover, Duration::from_millis(50)).await;
    let deletion = async {
        cluster.get("s1").freeze_shard.request().await;
        let deleted = cluster.metadata.delete_namespace_status(NAMESPACE);
        deleted.await.unwrap();
        controller.delete();
        oxia_rt::yield_now().await;
        assert_eq!(cluster.calls_of("s1", "DeleteShard"), Vec::<String>::new());
    };
    for name in PARENT.into_iter().chain(CHILDREN) {
        cluster
            .get(name)
            .delete_shard
            .answer(Ok(Default::default()));
    }
    // The children never answer, and the parent isn't elected as the round ends
    let (step, ()) = futures_util::join!(controller.cut_over(&split), deletion);
    step.unwrap_err();
    eventually(|| *cluster.owner.deleted.borrow() == [SHARD]).await;
    assert!(PARENT.iter().all(|name| !cluster.is_fenced(name)));
    controller.close().await;
}

/// A child that lacks a feature of the parent is refused until the split is given up. The parent was never frozen.
#[compio::test]
async fn test_a_child_without_a_feature_of_the_parent_ends_the_split() {
    let mut cluster = Cluster::new(parent()).await;
    cluster.periods.split = Duration::from_millis(50);
    let controller = cluster.steady_controller().await;
    for _ in 0..100 {
        cluster.empties(&CHILDREN);
        cluster.ends_observers("s1", 6);
        let refused = ProtocolError::UnsupportedFeatures;
        cluster.get("s1").add_follower.answer(Err(refused.into()));
        cluster.get("s1").add_follower.answer(Err(refused.into()));
    }
    cluster.elects_parent();
    controller.split(None, ensembles()).await.unwrap();
    let parent = cluster.wait_for_abort().await;
    assert_eq!(parent.term, TERM + 1);
    for name in PARENT {
        assert_eq!(cluster.calls_of(name, "FreezeShard"), Vec::<String>::new());
    }
    controller.close().await;
}

/// A coordinator in Go left the split, in any phase: these are the statuses that its SplitController stored. In
/// one it had fenced the members of the left child only, and in another it had elected that child.
#[compio::test]
async fn test_a_split_goes_on_from_the_status_of_go() {
    for (name, phase) in [
        ("started", SplitPhase::Bootstrap),
        ("bootstrap", SplitPhase::Bootstrap),
        ("catch_up", SplitPhase::CatchUp),
        ("cutover", SplitPhase::Cutover),
        ("finalize", SplitPhase::Finalize),
        ("finalize_reelecting", SplitPhase::Finalize),
    ] {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/shard/split");
        let yaml = std::fs::read_to_string(format!("{path}/{name}.yaml")).unwrap();
        let status = ClusterStatus::from_yaml(&yaml).unwrap();
        let shards = &status.namespaces[NAMESPACE].shards;
        assert_eq!(shards[&SHARD].split.phase, phase, "{name}");
        let left = shards[&LEFT].term;

        let config = Default::default();
        let cluster = Cluster::with_documents(config, status).await;
        cluster.serves_parent();
        // This one had begun, and may still empty members
        let has_begun = name == "bootstrap";
        if has_begun {
            cluster.elects_parent();
        }
        cluster.serves_split_from(phase);
        let controller = cluster.controller();
        cluster.wait_for_completion().await;
        // The term that its first election here follows
        let child = cluster.find(LEFT).await.unwrap();
        let expected = if has_begun { TERM + 1 } else { left.max(TERM) };
        assert_eq!(child.term, expected, "{name}");
        controller.close().await;
    }
}

/// The namespace is deleted between the check of the split and its store: its shard isn't split.
#[compio::test]
async fn test_a_split_stops_as_the_namespace_is_deleted() {
    let (cluster, controller) = steady().await;
    cluster.faults.hold_stores();
    let deletion = async {
        // While the ids are being stored
        oxia_rt::sleep(Duration::from_millis(20)).await;
        let deleted = cluster.metadata.delete_namespace_status(NAMESPACE);
        let release = async {
            oxia_rt::sleep(Duration::from_millis(20)).await;
            cluster.faults.release_stores();
        };
        let (deleted, ()) = futures_util::join!(deleted, release);
        deleted.unwrap();
    };
    let (split, ()) = futures_util::join!(controller.split(None, ensembles()), deletion);
    let error = split.unwrap_err().to_string();
    assert_eq!(error, "shard 5 is not in steady state");
    assert!(!cluster.shard().await.split.is_set());
    controller.close().await;
}

/// The parent elects as a data server that has a child too dies: the split starts over, waits for it, and is given
/// up without it. The parent goes on in the meantime, and never freezes.
#[compio::test]
async fn test_a_split_that_starts_over_without_a_member_is_given_up() {
    let mut split = split_in(SplitPhase::CatchUp);
    let metadata = split.parent.split.get_or_insert_default();
    metadata.parent_term_at_bootstrap = TERM - 1;
    for (_, child) in &mut split.children {
        child.term = TERM - 1;
    }
    let mut cluster = cluster_of(&split).await;
    cluster.periods.split = Duration::from_millis(100);
    cluster.serves_parent();
    cluster.get("l1").fail(unreachable());
    for _ in 0..100 {
        cluster.empties(&["l2", "l3", "r1", "r2", "r3"]);
        cluster.ends_observers("s1", 6);
    }
    cluster.elects_parent();
    let controller = cluster.controller();
    let parent = cluster.wait_for_abort().await;
    // The bootstrap had begun in the term of the parent
    assert_eq!(parent.term, TERM + 1);
    for name in PARENT {
        assert_eq!(cluster.calls_of(name, "AddFollower"), Vec::<String>::new());
        assert_eq!(cluster.calls_of(name, "FreezeShard"), Vec::<String>::new());
    }
    controller.close().await;
}

/// The worker looks at a split whose namespace is being deleted, before the deletion ends the worker: the children are
/// the deletion's, also once the time for the split is over.
#[compio::test]
async fn test_a_step_leaves_a_split_that_is_being_deleted() {
    let (cluster, controller, _) = idle_in(SplitPhase::CatchUp).await;
    let deleted = cluster.metadata.delete_namespace_status(NAMESPACE);
    deleted.await.unwrap();
    let split = cluster.split().await;
    assert!(!controller.take_step(Instant::now()).await.unwrap());
    assert!(cluster.owner.ended.borrow().is_empty());
    assert_eq!(cluster.split().await, split);
    controller.close().await;
}

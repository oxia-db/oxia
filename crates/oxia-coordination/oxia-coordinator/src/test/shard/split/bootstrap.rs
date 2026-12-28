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

use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::{ClusterConfiguration, ClusterStatus, Namespace, SplitPhase};
use oxia_proto::replication::{Feature, KeySortingType};

use super::*;
use crate::shard::split::tests::fixtures::*;
use crate::shard::tests::fixtures::*;

/// The members of the children are emptied, and fenced in the term of the parent, in which its leader streams to
/// them: Go's TestSplitController_ChildrenFencedAtParentTerm, TestSplitController_BootstrapAddsEveryChildMemberAsObserver
/// and TestSplitController_ObserversGetParentRange.
#[compio::test]
async fn test_split_controller_children_fenced_at_parent_term() {
    let (cluster, controller, split) = idle_in(SplitPhase::Bootstrap).await;
    cluster.empties(&CHILDREN);
    cluster.takes_observers("s1", 6);
    controller.bootstrap(&split).await.unwrap();

    for (id, members) in [(LEFT, LEFT_MEMBERS), (RIGHT, RIGHT_MEMBERS)] {
        for name in members {
            let expected = [
                format!("DeleteShard shard={id} term={TERM}"),
                format!("NewTerm shard={id} term={TERM}"),
            ];
            assert_eq!(cluster.get(name).calls(), expected, "{name}");
        }
    }
    let requests = cluster.get("s1").add_follower.take_requests();
    let mut observers = Vec::new();
    for request in &requests {
        assert_eq!((request.shard, request.term), (SHARD, TERM));
        assert!(request.observer);
        assert_eq!(request.follower_head_entry_id.offset, -1);
        let (min, max) = match request.target_shard {
            Some(LEFT) => (0, 500),
            Some(RIGHT) => (501, 1000),
            other => panic!("{other:?}"),
        };
        let range = &request.split_hash_range;
        assert_eq!(
            (range.min_hash_inclusive, range.max_hash_inclusive),
            (min, max)
        );
        let range = &request.split_parent_hash_range;
        assert_eq!(
            (range.min_hash_inclusive, range.max_hash_inclusive),
            (0, 1000)
        );
        observers.push(text(&request.follower_name));
    }
    observers.sort_unstable();
    assert_eq!(observers, CHILDREN.map(|name| server(name).internal));

    let stored = cluster.split().await;
    assert_eq!(stored.parent.split.phase, SplitPhase::CatchUp);
    assert_eq!(stored.parent.split.parent_term_at_bootstrap, TERM);
    for (_, child) in &stored.children {
        assert_eq!(child.term, TERM);
        assert!(names(&child.ensemble).contains(&child.leader.name_or_default()));
    }
    controller.close().await;
}

/// The settings of the namespace reach the children: those of Go's TestSplitController_ChildrenInheritNamespaceTermOptions.
#[compio::test]
async fn test_split_controller_children_inherit_namespace_term_options() {
    let config = ClusterConfiguration {
        namespaces: vec![Namespace {
            name: NAMESPACE.to_owned(),
            initial_shard_count: 1,
            replication_factor: 3,
            notifications_enabled: Some(false),
            key_sorting: "natural".to_owned(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let cluster = Cluster::with_documents(config, ClusterStatus::default()).await;
    let controller = cluster.controller();
    settled(&controller).await;
    let namespace = Default::default();
    let created = cluster
        .metadata
        .create_namespace_status(NAMESPACE, namespace);
    created.await.unwrap();
    let split = split_in(SplitPhase::Bootstrap);
    cluster.store_split(&split).await;
    cluster.empties(&CHILDREN);
    cluster.takes_observers("s1", 6);
    controller.bootstrap(&split).await.unwrap();
    for name in CHILDREN {
        let request = cluster.get(name).new_term.request().await;
        assert!(!request.options.enable_notifications, "{name}");
        assert_eq!(request.options.key_sorting, KeySortingType::NATURAL);
    }
    controller.close().await;
}

/// A member that can't be emptied, or that isn't empty then, gets no stream, and the others are enough. It can't
/// be the one that has the data of the child: Go's TestSplitController_ChildFencingPartialSuccess and
/// TestSplitController_ChildEnsembleMemberDiesDuringBootstrap.
#[compio::test]
async fn test_split_controller_child_ensemble_member_dies_during_bootstrap() {
    let (cluster, controller, split) = idle_in(SplitPhase::Bootstrap).await;
    cluster.get("l1").fail(unreachable());
    // The last leader of the parent came in between, with its data
    cluster
        .get("r2")
        .delete_shard
        .answer(Ok(Default::default()));
    cluster.fences("r2", TERM - 1, 20);
    cluster.empties(&["l2", "l3", "r1", "r3"]);
    cluster.takes_observers("s1", 4);
    controller.bootstrap(&split).await.unwrap();
    let requests = cluster.get("s1").add_follower.take_requests();
    let mut observers: Vec<_> = requests.iter().map(|r| text(&r.follower_name)).collect();
    observers.sort_unstable();
    assert_eq!(observers, ["l2:8191", "l3:8191", "r1:8191", "r3:8191"]);
    let stored = cluster.split().await;
    assert_ne!(stored.children[0].1.leader.name_or_default(), "l1");
    assert_ne!(stored.children[1].1.leader.name_or_default(), "r2");
    controller.close().await;
}

/// Without a majority of a child, the parent streams to nobody. The term is stored all the same: the namespace
/// can be deleted then, which the members refuse in an earlier term. Go's TestSplitControllerFenceAndResetChildReturnsErrors
/// too.
#[compio::test]
async fn test_split_controller_run_bootstrap_requires_a_majority_of_each_child() {
    let (cluster, controller, split) = idle_in(SplitPhase::Bootstrap).await;
    cluster.empties(&["l1", "l2", "l3", "r1"]);
    // Neither the deletion nor the fence may fail
    cluster.get("r2").fail(unreachable());
    cluster
        .get("r3")
        .delete_shard
        .answer(Ok(Default::default()));
    cluster.misses_fence("r3");
    cluster.takes_observers("s1", 3);
    let error = controller.bootstrap(&split).await.unwrap_err();
    assert!(
        matches!(error, CoordinatorError::QuorumMissing(_)),
        "{error}"
    );
    let stored = cluster.split().await;
    assert_eq!(stored.parent, split.parent);
    for (_, child) in &stored.children {
        assert_eq!((child.term, child.leader.is_set()), (TERM, false));
    }
    controller.close().await;
}

/// Once a bootstrap has begun, a member that can't be emptied may have entries of an earlier term, which the parent
/// never committed: the split waits for it, and streams to nobody. The children say so in what is stored, also those
/// of Go's coordinator, which start in the term 0, and after another coordinator took over.
#[compio::test]
async fn test_a_bootstrap_that_isnt_the_first_one_empties_every_member() {
    for before in [0, TERM - 1, TERM] {
        let (cluster, controller, mut split) = idle_in(SplitPhase::CatchUp).await;
        for (_, child) in &mut split.children {
            child.term = before;
        }
        cluster.store_split(&split).await;
        // A bootstrap in this term is one of this coordinator
        cluster.ends_observers("s1", 18);
        cluster.empties(&["l1", "l2", "r1", "r2", "r3"]);
        cluster.get("l3").fail(unreachable());
        let error = controller.bootstrap(&split).await.unwrap_err();
        assert!(
            matches!(error, CoordinatorError::SplitNotReady(_)),
            "{before}: {error}"
        );
        assert_eq!(cluster.calls_of("s1", "AddFollower"), Vec::<String>::new());
        let split = cluster.split().await;
        assert_eq!(split.parent.split.phase, SplitPhase::Bootstrap);

        // One that has entries is as one that doesn't answer
        cluster.get("l3").recover();
        let l3 = cluster.get("l3");
        l3.delete_shard.answer(Ok(Default::default()));
        cluster.fences("l3", TERM - 1, 110);
        cluster.empties(&["l1", "l2", "r1", "r2", "r3"]);
        controller.bootstrap(&split).await.unwrap_err();
        assert_eq!(cluster.calls_of("s1", "AddFollower"), Vec::<String>::new());

        cluster.empties(&CHILDREN);
        cluster.takes_observers("s1", 6);
        controller.bootstrap(&split).await.unwrap();
        assert_eq!(cluster.calls_of("s1", "AddFollower").len(), 6);
        controller.close().await;
    }
}

/// The members have the data of an earlier term of the parent: it is deleted in the new one, before the leader of
/// the new term streams to them: Go's TestSplitController_BootstrapResetsChildMembersAfterParentElection.
#[compio::test]
async fn test_split_controller_bootstrap_resets_child_members_after_parent_election() {
    let (cluster, controller, mut split) = idle_in(SplitPhase::CatchUp).await;
    split.parent.term = TERM + 1;
    split.parent.leader = server("s2").into();
    cluster.store_split(&split).await;
    cluster.empties(&CHILDREN);
    cluster.takes_observers("s2", 6);
    controller.bootstrap(&split).await.unwrap();
    for name in CHILDREN {
        let deleted = cluster.calls_of(name, "DeleteShard");
        assert_eq!(deleted.len(), 1, "{name}");
        assert!(deleted[0].ends_with("term=6"), "{name}: {deleted:?}");
    }
    // The streams of the leader before ended with its term
    assert_eq!(cluster.get("s1").calls(), Vec::<String>::new());
    assert_eq!(
        cluster.calls_of("s2", "RemoveObserver"),
        Vec::<String>::new()
    );
    let stored = cluster.split().await;
    assert_eq!(stored.parent.split.parent_term_at_bootstrap, TERM + 1);
    assert_eq!(stored.parent.split.phase, SplitPhase::CatchUp);
    controller.close().await;
}

/// Another try in the same term ends the streams of the first one before it empties the members.
#[compio::test]
async fn test_another_bootstrap_in_a_term_ends_the_streams_of_the_first_one() {
    let (cluster, controller, split) = idle_in(SplitPhase::Bootstrap).await;
    cluster.empties(&CHILDREN);
    cluster.takes_observers("s1", 5);
    let refused = ProtocolError::UnsupportedFeatures;
    cluster.get("s1").add_follower.answer(Err(refused.into()));
    controller.bootstrap(&split).await.unwrap_err();
    assert_eq!(
        cluster.calls_of("s1", "RemoveObserver"),
        Vec::<String>::new()
    );

    let split = cluster.split().await;
    // One that isn't told ends the try: a member would be emptied under its stream
    cluster.ends_observers("s1", 5);
    cluster.get("s1").remove_observer.answer(Err(unreachable()));
    let before: Vec<_> = CHILDREN.map(|name| cluster.get(name).calls().len()).into();
    controller.bootstrap(&split).await.unwrap_err();
    let after: Vec<_> = CHILDREN.map(|name| cluster.get(name).calls().len()).into();
    assert_eq!(before, after);

    cluster.get("s1").remove_observer.take_requests();
    cluster.ends_observers("s1", 6);
    cluster.empties(&CHILDREN);
    cluster.takes_observers("s1", 6);
    controller.bootstrap(&split).await.unwrap();
    let ended = cluster.get("s1").remove_observer.take_requests();
    let ended = ended
        .iter()
        .map(|r| (r.target_shard, text(&r.follower_name)));
    let members = LEFT_MEMBERS.map(|name| (LEFT, server(name).internal));
    let members = members
        .into_iter()
        .chain(RIGHT_MEMBERS.map(|name| (RIGHT, server(name).internal)));
    assert!(ended.eq(members));
    controller.close().await;
}

/// The leader of the parent refuses a child whose members don't all support its features: Go's
/// TestSplitController_ChildEnsembleWithoutParentFeature.
#[compio::test]
async fn test_split_controller_child_ensemble_without_parent_feature() {
    let (cluster, controller, split) = idle_in(SplitPhase::Bootstrap).await;
    let required = Feature::FEATURE_DB_CHECKSUM;
    cluster.get("s1").set_enabled_features(&[required]);
    for name in ["l1", "l2", "l3", "r1", "r3"] {
        cluster.owner.supports(name, &[required]);
    }
    cluster.empties(&CHILDREN);
    cluster.takes_observers("s1", 6);
    let error = controller.bootstrap(&split).await.unwrap_err();
    let refused = matches!(
        error,
        CoordinatorError::CallRefused(ProtocolError::UnsupportedFeatures)
    );
    assert!(refused, "{error}");
    assert_eq!(
        cluster.split().await.parent.split.phase,
        SplitPhase::Bootstrap
    );
    controller.close().await;
}

#[compio::test]
async fn test_split_controller_run_bootstrap_requires_steady_parent() {
    let (cluster, controller, mut split) = idle_in(SplitPhase::Bootstrap).await;
    split.parent.status = ShardStatus::Election.into();
    split.parent.leader = None.into();
    cluster.store_split(&split).await;
    let error = controller.bootstrap(&split).await.unwrap_err();
    assert!(
        matches!(error, CoordinatorError::SplitNotReady(_)),
        "{error}"
    );
    assert!(
        CHILDREN
            .iter()
            .all(|name| cluster.get(name).calls().is_empty())
    );
    controller.close().await;
}

/// The parent elects while the members are being emptied: its new leader stays, and the split stays in the
/// bootstrap, for the next step to start over.
#[compio::test]
async fn test_split_controller_bootstrap_keeps_concurrent_parent_election() {
    let (cluster, controller, split) = idle_in(SplitPhase::Bootstrap).await;
    let election = async {
        cluster.get("l1").delete_shard.request().await;
        cluster
            .change(|parent| {
                parent.term += 1;
                parent.leader = server("s2").into();
            })
            .await;
        cluster.empties(&CHILDREN);
        cluster.takes_observers("s1", 6);
    };
    let (step, ()) = futures_util::join!(controller.bootstrap(&split), election);
    let error = step.unwrap_err();
    assert!(matches!(error, CoordinatorError::SplitOutdated), "{error}");
    let parent = cluster.shard().await;
    assert_eq!(
        (parent.term, parent.leader.name_or_default()),
        (TERM + 1, "s2")
    );
    assert_eq!(parent.split.phase, SplitPhase::Bootstrap);
    controller.close().await;
}

/// A coordinator that doesn't lead any more makes no call: Go's TestSplitControllerRunBootstrapReturnsBootstrapRecordErrors
/// for the first store, and for the last one.
#[compio::test]
async fn test_split_controller_run_bootstrap_returns_bootstrap_record_errors() {
    let (cluster, controller, split) = idle_in(SplitPhase::Bootstrap).await;
    cluster.faults.stores.set(1);
    controller.bootstrap(&split).await.unwrap_err();
    assert!(
        CHILDREN
            .iter()
            .all(|name| cluster.get(name).calls().is_empty())
    );

    cluster.faults.stores_before.set(1);
    cluster.faults.stores.set(1);
    cluster.empties(&CHILDREN);
    cluster.takes_observers("s1", 6);
    let step = oxia_rt::timeout(Duration::from_secs(10), controller.bootstrap(&split));
    step.await.unwrap().unwrap_err();
    assert_eq!(
        cluster.split().await.parent.split.phase,
        SplitPhase::Bootstrap
    );
    controller.close().await;
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

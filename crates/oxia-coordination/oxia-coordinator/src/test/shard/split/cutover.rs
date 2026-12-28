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

use std::time::{Duration, Instant};

use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::{ShardStatus, SplitPhase};

use super::*;
use crate::shard::split::tests::fixtures::*;
use crate::shard::tests::fixtures::*;

/// A round that a test waits for.
const ROUND: Duration = Duration::from_millis(50);

/// `s2` and `s3` take the parent to the term after [`TERM`], which `s2` leads.
fn elects(cluster: &Cluster) {
    cluster.misses_fence("s1");
    cluster.fences("s2", TERM, 110);
    cluster.fences("s3", TERM, 109);
    cluster.leads("s2");
}

/// The parent has a new leader, in a term that the split doesn't know: it starts over.
async fn assert_starts_over(cluster: &Cluster) {
    let parent = cluster.wait_for_leader("s2", TERM + 1).await;
    assert_eq!(parent.split.phase, SplitPhase::Cutover);
    assert_eq!(parent.split.parent_term_at_bootstrap, TERM);
}

/// The parent is frozen, and has no leader any more once a majority of each child has its last entry.
#[compio::test]
async fn test_split_controller_run_cutover() {
    let (cluster, controller, split) = idle_in(SplitPhase::Cutover).await;
    cluster.freezes("s1", 107);
    cluster.apply(&["l3", "l2", "r3", "r2"], 107);
    controller.cut_over(&split).await.unwrap();
    let request = cluster.get("s1").freeze_shard.expect(SHARD, TERM).await;
    assert!(request.frozen);
    let stored = cluster.split().await;
    assert_eq!(stored.parent.split.phase, SplitPhase::Finalize);
    assert_eq!(stored.parent.status, ShardStatus::Election);
    assert_eq!(
        (stored.parent.term, stored.parent.leader.is_set()),
        (TERM + 1, false)
    );
    // Go's coordinator has them lead the children, if it goes on with the split
    for (child, applied) in stored.children.iter().zip([["l2", "l3"], ["r2", "r3"]]) {
        assert!(applied.contains(&child.1.leader.name_or_default()));
        assert_eq!(child.1.term, TERM);
    }
    // Nothing else was said to the members of the parent
    assert_eq!(cluster.get("s1").calls().len(), 1);
    controller.close().await;
}

/// The children don't get the last entries: the parent goes on in a new term, as the freeze ends with the one
/// that it is in, and the split starts over.
#[compio::test]
async fn test_a_cutover_that_expires_elects_the_parent() {
    let (cluster, controller, split) = idle_with_round(SplitPhase::Cutover, ROUND).await;
    for _ in 0..100 {
        cluster.freezes("s1", 107);
    }
    cluster.apply(&["l1", "l2", "r1"], 107);
    cluster.apply(&["r2"], 106);
    elects(&cluster);
    let error = controller.cut_over(&split).await.unwrap_err();
    assert!(
        matches!(error, CoordinatorError::DeadlineExceeded),
        "{error}"
    );
    assert_starts_over(&cluster).await;
    let requests = cluster.get("s1").freeze_shard.take_requests();
    assert!(requests.len() > 1);
    assert!(requests.iter().all(|request| request.frozen));
    controller.close().await;
}

/// The leader of the parent dies, or restarts, before the freeze or after it: the parent elects at once, and not
/// as the round ends. Go's TestSplitControllerRunCutoverReturnsErrors.
#[compio::test]
async fn test_a_cutover_ends_as_the_leader_of_the_parent_fails() {
    for is_frozen_before in [false, true] {
        let (cluster, controller, split) = idle_in(SplitPhase::Cutover).await;
        if is_frozen_before {
            cluster.freezes("s1", 107);
        }
        let failed = ProtocolError::NodeIsNotLeader;
        cluster.get("s1").freeze_shard.answer(Err(failed.into()));
        elects(&cluster);
        let start = Instant::now();
        let error = controller.cut_over(&split).await.unwrap_err();
        assert!(matches!(error, CoordinatorError::CallRefused(_)), "{error}");
        assert!(start.elapsed() < Duration::from_secs(5));
        assert_starts_over(&cluster).await;
        controller.close().await;
    }
}

/// The leader of the parent is reported as failed while the children get its last entries: the election waits, and
/// finds the split past the point of no return. Go's TestSplitController_ParentElectionAfterPointOfNoReturn.
#[compio::test]
async fn test_split_controller_parent_election_after_point_of_no_return() {
    let (cluster, controller, split) = idle_in(SplitPhase::Cutover).await;
    cluster.freezes("s1", 107);
    let failure = async {
        cluster.get("s1").freeze_shard.request().await;
        controller.data_server_failed("s1");
        controller.refresh();
        oxia_rt::yield_now().await;
        cluster.freezes("s1", 107);
        cluster.apply(&["l1", "l2", "r1", "r2"], 107);
    };
    let (step, ()) = futures_util::join!(controller.cut_over(&split), failure);
    step.unwrap();
    settled(&controller).await;
    settled(&controller).await;
    let parent = cluster.shard().await;
    assert_eq!(parent.split.phase, SplitPhase::Finalize);
    assert_eq!((parent.term, parent.leader.is_set()), (TERM + 1, false));
    assert!(PARENT.iter().all(|name| !cluster.is_fenced(name)));
    // Nor by any other way
    let error = controller.transfer_leader("s2").await.unwrap_err();
    assert!(
        matches!(error, CoordinatorError::ShardNotElectable(_)),
        "{error}"
    );
    controller.close().await;
}

/// The store of the point of no return fails, in the moment in which the leader of the parent does: the parent
/// elects if the store wasn't applied, and never again if it was.
#[compio::test]
async fn test_the_store_of_the_point_of_no_return_fails() {
    for is_applied in [false, true] {
        let (cluster, controller, split) = idle_in(SplitPhase::Cutover).await;
        cluster.faults.stores.set(1);
        cluster.faults.is_applied.set(is_applied);
        cluster.freezes("s1", 107);
        let failure = async {
            cluster.get("s1").freeze_shard.request().await;
            controller.data_server_failed("s1");
            oxia_rt::yield_now().await;
            cluster.freezes("s1", 107);
            cluster.apply(&["l1", "l2", "r1", "r2"], 107);
        };
        if !is_applied {
            elects(&cluster);
        }
        let (step, ()) = futures_util::join!(controller.cut_over(&split), failure);
        let error = step.unwrap_err();
        assert!(
            matches!(error, CoordinatorError::MetadataFailed(_)),
            "{error}"
        );
        // The parent was left frozen, for the next step
        settled(&controller).await;
        settled(&controller).await;
        if is_applied {
            let parent = cluster.shard().await;
            assert_eq!(parent.split.phase, SplitPhase::Finalize);
            assert_eq!((parent.term, parent.leader.is_set()), (TERM + 1, false));
            assert!(PARENT.iter().all(|name| !cluster.is_fenced(name)));
        } else {
            assert_starts_over(&cluster).await;
        }
        controller.close().await;
    }
}

/// An election of the parent has its turn before the cutover, which then changes nothing: Go's
/// TestSplitController_ParentElectionBeforePointOfNoReturn and
/// TestSplitControllerRunCutoverResetsToBootstrapOnParentElection.
#[compio::test]
async fn test_split_controller_parent_election_before_point_of_no_return() {
    let (cluster, controller, split) = idle_in(SplitPhase::Cutover).await;
    let by_another = |parent: &mut oxia_proto::io::oxia::proto::v1::ShardMetadata| {
        parent.term += 1;
        parent.leader = server("s2").into();
    };
    cluster.change(by_another).await;
    // Such as from a leader of the last term that is cut off from the others
    cluster.freezes("s1", 107);
    cluster.apply(&["l1", "l2", "r1", "r2"], 107);
    let error = controller.cut_over(&split).await.unwrap_err();
    assert!(matches!(error, CoordinatorError::SplitOutdated), "{error}");
    let parent = cluster.shard().await;
    assert_eq!(
        (parent.term, parent.leader.name_or_default()),
        (TERM + 1, "s2")
    );
    assert_eq!(parent.split.phase, SplitPhase::Cutover);
    controller.close().await;
}

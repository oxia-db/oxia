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

use oxia_proto::io::oxia::proto::v1::{ShardStatus, SplitPhase};
use oxia_proto::replication::NewTermOptions;

use super::*;
use crate::shard::split::tests::fixtures::*;
use crate::shard::tests::fixtures::*;

/// The parent is fenced in the term of the point of no return, by a majority: Go's
/// TestSplitController_ParentFencingPartialFailure.
#[compio::test]
async fn test_split_controller_parent_fencing_partial_failure() {
    let (cluster, controller, split) = idle_in(SplitPhase::Finalize).await;
    cluster.fences("s1", TERM, 107);
    cluster.fences("s2", TERM, 107);
    cluster.misses_fence("s3");
    controller.complete(&split).await.unwrap();
    for name in PARENT {
        let request = cluster.get(name).new_term.expect(SHARD, TERM + 1).await;
        assert_eq!(*request.options, NewTermOptions::default());
    }
    assert_eq!(cluster.shard().await.status, ShardStatus::Deleting);
    for id in [LEFT, RIGHT] {
        let child = cluster.find(id).await.unwrap();
        assert_eq!(child.status, ShardStatus::Election);
        assert!(!child.split.is_set());
    }
    // Their own controllers elect them
    assert!(
        CHILDREN
            .iter()
            .all(|name| cluster.get(name).calls().is_empty())
    );
    controller.close().await;
}

/// Nothing changes until a majority of the parent is fenced, and it can be tried again: a leader could still serve
/// the clients. Go's TestSplitController_FinalizeRetriesAfterFailure and
/// TestSplitControllerRunFinalizeReturnsDetachError.
#[compio::test]
async fn test_split_controller_finalize_retries_after_failure() {
    let (cluster, controller, split) = idle_in(SplitPhase::Finalize).await;
    cluster.fences("s1", TERM, 107);
    cluster.misses_fence("s2");
    cluster.misses_fence("s3");
    let error = controller.complete(&split).await.unwrap_err();
    assert!(matches!(error, CtlError::QuorumMissing(_)), "{error}");
    assert_eq!(cluster.split().await, split);

    cluster.faults.stores.set(1);
    for _ in 0..2 {
        for name in PARENT {
            cluster.fences(name, TERM, 107);
        }
    }
    controller.complete(&split).await.unwrap_err();
    assert_eq!(cluster.split().await, split);
    controller.complete(&split).await.unwrap();
    assert_eq!(cluster.shard().await.status, ShardStatus::Deleting);
    controller.close().await;
}

/// Without one of the children, the parent stays, as it may be all that is left of the data: Go's
/// TestSplitController_DetachChildrenIsAllOrNothing and TestSplitControllerRunStopsFinalizeWhenChildIsRemoved.
#[compio::test]
async fn test_split_controller_detach_children_is_all_or_nothing() {
    let (cluster, controller, _) = idle_in(SplitPhase::Finalize).await;
    let deleted = cluster.metadata.delete_shard_status(NAMESPACE, LEFT);
    deleted.await.unwrap();
    let split = cluster.split().await;
    let error = controller.complete(&split).await.unwrap_err();
    assert!(matches!(error, CtlError::SplitNotReady(_)), "{error}");
    assert_eq!(cluster.split().await, split);
    assert!(PARENT.iter().all(|name| !cluster.is_fenced(name)));
    controller.close().await;
}

/// The parent may be frozen, and streams to the children, so it gets a new term first, whatever the phase. The
/// split is removed whole then: Go's TestSplitController_AbortStoresWholeSplitOrNone.
#[compio::test]
async fn test_split_controller_abort_stores_whole_split_or_none() {
    for phase in [
        SplitPhase::Bootstrap,
        SplitPhase::CatchUp,
        SplitPhase::Cutover,
    ] {
        let (cluster, controller, mut split) = idle_in(phase).await;
        // A bootstrap that has begun
        for (_, child) in &mut split.children {
            child.term = TERM;
        }
        cluster.store_split(&split).await;
        for name in PARENT {
            cluster.fences(name, TERM, 107);
        }
        for name in PARENT {
            cluster.leads(name);
        }
        controller.abort(&split).await.unwrap();
        let elected = cluster.split().await;
        assert_eq!(elected.parent.status, ShardStatus::SteadyState);
        assert_eq!(elected.parent.term, TERM + 1);
        assert_eq!(elected.children, split.children);

        controller.abort(&elected).await.unwrap();
        let parent = cluster.shard().await;
        assert_eq!((parent.term, parent.split.is_set()), (TERM + 1, false));
        assert!(parent.leader.is_set());
        for id in [LEFT, RIGHT] {
            let child = cluster.find(id).await.unwrap();
            assert_eq!(child.status, ShardStatus::Deleting);
            assert_eq!(child.pending_delete_shard_nodes.len(), 3);
        }
        controller.close().await;
    }
}

/// The parent can't elect: it has a new term, and no leader, so the next try gives the split up. Go's
/// TestSplitControllerAbortRemovesSplitWithoutParentLeader.
#[compio::test]
async fn test_split_controller_abort_removes_split_without_parent_leader() {
    let (cluster, controller, split) = idle_in(SplitPhase::Cutover).await;
    for name in PARENT {
        cluster.get(name).fail(unreachable());
    }
    let error = controller.abort(&split).await.unwrap_err();
    assert!(matches!(error, CtlError::QuorumMissing(_)), "{error}");
    let split = cluster.split().await;
    assert_eq!(split.parent.status, ShardStatus::Election);
    controller.abort(&split).await.unwrap();
    assert!(!cluster.shard().await.split.is_set());
    controller.close().await;
}

/// Go's TestSplitController_AbortReturnsShardStatusLoadError and TestSplitControllerAbortReturnsStatusErrors: the
/// split is kept until the end is stored.
#[compio::test]
async fn test_split_controller_abort_returns_status_errors() {
    let (cluster, controller, split) = idle_in(SplitPhase::Bootstrap).await;
    cluster.faults.stores.set(1);
    controller.abort(&split).await.unwrap_err();
    assert_eq!(cluster.split().await, split);
    // A child is gone: the other one goes too
    let deleted = cluster.metadata.delete_shard_status(NAMESPACE, RIGHT);
    deleted.await.unwrap();
    controller.abort(&split).await.unwrap();
    assert!(!cluster.shard().await.split.is_set());
    let left = cluster.find(LEFT).await.unwrap();
    assert_eq!(left.status, ShardStatus::Deleting);
    assert_eq!(cluster.find(RIGHT).await, None);
    controller.close().await;
}

/// The workers of the last term of the parent end first: the one that brings a late member in would have the last
/// leader go on.
#[compio::test]
async fn test_the_end_of_a_split_ends_the_workers_of_the_parent() {
    let (cluster, controller, _) = idle_in(SplitPhase::Cutover).await;
    cluster.misses_fence("s1");
    cluster.fences("s2", TERM, 107);
    cluster.fences("s3", TERM, 106);
    cluster.leads("s2");
    controller.data_server_failed("s1");
    cluster.wait_for_leader("s2", TERM + 1).await;
    // The worker asks s1 again and again
    for _ in 0..100 {
        cluster.misses_fence("s1");
    }
    eventually(|| cluster.calls_of("s1", "NewTerm").len() > 2).await;

    cluster
        .change(|parent| {
            parent.split.get_or_insert_default().phase = SplitPhase::Finalize.into();
            parent.term += 1;
            parent.leader = None.into();
            parent.status = ShardStatus::Election.into();
        })
        .await;
    cluster.fences("s2", TERM + 1, 107);
    cluster.fences("s3", TERM + 1, 107);
    controller.complete(&cluster.split().await).await.unwrap();
    assert_eq!(cluster.shard().await.status, ShardStatus::Deleting);
    let last = format!("shard=5 term={}", TERM + 2);
    assert_eq!(cluster.calls_of("s1", "NewTerm").last(), Some(&last));
    oxia_rt::sleep(10 * cluster.periods.retry).await;
    assert_eq!(cluster.calls_of("s1", "NewTerm").last(), Some(&last));
    controller.close().await;
}

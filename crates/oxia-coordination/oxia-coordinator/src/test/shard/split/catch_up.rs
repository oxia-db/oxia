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

use oxia_proto::io::oxia::proto::v1::SplitPhase;
use oxia_proto::replication::ServingStatus;

use crate::rpc::tests::get_status_response;
use crate::shard::split::tests::fixtures::*;
use crate::shard::tests::fixtures::*;

/// How long nothing may happen.
const QUIET: Duration = Duration::from_millis(50);

/// The round asks for what the parent has committed, and goes to the cutover.
#[compio::test]
async fn test_a_round_waits_for_what_the_parent_has_committed() {
    let (cluster, controller, split) = idle_in(SplitPhase::CatchUp).await;
    let status = get_status_response(TERM, ServingStatus::LEADER, 109, 105);
    cluster.get("s1").get_status.answer(Ok(status));
    cluster.apply(&["l1", "l3", "r2", "r3"], 105);
    controller.catch_up(&split).await.unwrap();
    assert_eq!(
        cluster.split().await.parent.split.phase,
        SplitPhase::Cutover
    );
    controller.close().await;
}

/// Two members of each child have to have applied the entries, whichever they are, and one of them is returned:
/// one that only has the entries doesn't count, nor one that doesn't answer. Go's
/// TestSplitController_ChildQuorumCommitRetry, TestSplitController_ChildFollowersDeadCommitStalls and
/// TestSplitController_CutoverWaitsForChildrenToApplyTail too.
#[compio::test]
async fn test_split_controller_cutover_waits_for_child_majority() {
    let (cluster, controller, split) = idle_in(SplitPhase::Cutover).await;
    cluster.apply(&["l2", "r1", "r2"], 105);
    let received = get_status_response(TERM, ServingStatus::FOLLOWER, 105, 104);
    cluster.get("l1").get_status.answer(Ok(received));
    cluster.get("l3").get_status.answer(Err(unreachable()));
    let mut wait = std::pin::pin!(controller.wait_for_children(&split, 105));
    assert!(oxia_rt::timeout(QUIET, wait.as_mut()).await.is_err());
    // It is asked again
    cluster.apply(&["l1"], 106);
    let applied = wait.await;
    assert!(["l1", "l2"].contains(&applied[0].name_or_default()));
    assert!(["r1", "r2"].contains(&applied[1].name_or_default()));
    controller.close().await;
}

/// A round that ends too soon leaves the split where it is: the next one asks the parent again.
#[compio::test]
async fn test_a_round_that_expires_leaves_the_split() {
    let (cluster, controller, split) = idle_with_round(SplitPhase::CatchUp, QUIET).await;
    cluster.answers_status("s1", TERM, ServingStatus::LEADER, 105);
    cluster.apply(&["l1", "l2", "r1"], 105);
    controller.catch_up(&split).await.unwrap();
    assert_eq!(cluster.split().await, split);
    controller.close().await;
}

#[compio::test]
async fn test_split_controller_run_catch_up_round_requires_parent_leader() {
    let (cluster, controller, split) = idle_in(SplitPhase::CatchUp).await;
    cluster.get("s1").fail(unreachable());
    controller.catch_up(&split).await.unwrap_err();
    assert!(
        CHILDREN
            .iter()
            .all(|name| cluster.get(name).calls().is_empty())
    );
    assert_eq!(cluster.split().await, split);
    controller.close().await;
}

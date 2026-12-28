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
use crate::shard::split::tests::fixtures::*;
use crate::shard::tests::fixtures::*;

/// The stored documents of the split, step after step, on a parent in the first term of a shard: Go's
/// TestSplitController_PhaseTransitions, and what each step stores beside the phase.
#[test]
fn test_split_controller_phase_transitions() {
    let mut split = split_in(SplitPhase::Bootstrap);
    split.parent.term = 0;
    let leaders = || vec![server("l2"), server("r2")];

    Step::Bootstrap.make(&mut split);
    assert_phase(&split, SplitPhase::Bootstrap);
    split.parent.term = TERM;
    Step::Bootstrap.make(&mut split);
    for (_, child) in &split.children {
        assert_eq!((child.term, child.leader.is_set()), (TERM, false));
    }

    Step::CatchUp { leaders: leaders() }.make(&mut split);
    assert_phase(&split, SplitPhase::CatchUp);
    let recorded = &split.parent.split;
    assert_eq!(recorded.parent_term_at_bootstrap, TERM);
    let expected = [(LEFT, "l2:8191".to_owned()), (RIGHT, "r2:8191".to_owned())];
    assert_eq!(recorded.child_leaders_at_bootstrap, expected.into());
    assert_eq!(child_leaders(&split), ["l2", "r2"]);

    Step::Cutover.make(&mut split);
    assert_phase(&split, SplitPhase::Cutover);
    assert_eq!(split.parent.leader.name_or_default(), "s1");

    let leaders = vec![server("l3"), server("r1")];
    let mut completed = split.clone();
    Step::Finalize { leaders }.make(&mut completed);
    assert_phase(&completed, SplitPhase::Finalize);
    assert_eq!(child_leaders(&completed), ["l3", "r1"]);
    let parent = &completed.parent;
    assert_eq!((parent.term, parent.leader.is_set()), (TERM + 1, false));
    assert_eq!(parent.status, ShardStatus::Election);

    Step::Complete.make(&mut completed);
    assert_eq!(completed.parent.status, ShardStatus::Deleting);
    assert!(!completed.parent.split.is_set());
    for (_, child) in &completed.children {
        // As a shard that needs its first leader, in the term after this one
        assert_eq!((child.term, child.leader.is_set()), (TERM, false));
        assert_eq!(child.status, ShardStatus::Election);
        assert!(!child.split.is_set());
        assert_eq!(child.ensemble.len(), 3);
    }

    Step::Abort.make(&mut split);
    assert_eq!(split.parent.status, ShardStatus::SteadyState);
    assert_eq!(split.parent.leader.name_or_default(), "s1");
    assert!(!split.parent.split.is_set());
    for (_, child) in &split.children {
        assert_eq!(child.status, ShardStatus::Deleting);
        assert!(!child.split.is_set());
        assert_eq!((child.term, child.ensemble.len()), (TERM, 0));
        assert_eq!(child.pending_delete_shard_nodes.len(), 3);
    }
}

/// What came since the step looked at the parent stays, and nothing of the step is stored: an election, another
/// step, and the deletion of the namespace. Go's TestSplitController_ParentElectionAfterSplitCompleted too.
#[compio::test]
async fn test_a_step_stores_nothing_once_the_parent_has_changed() {
    for (step, change) in [
        (
            Step::Cutover,
            (|parent| parent.term += 1) as fn(&mut ShardMetadata),
        ),
        (Step::Complete, |parent| {
            parent.status = ShardStatus::Deleting.into();
        }),
        (Step::Abort, |parent| {
            parent.split.get_or_insert_default().phase = SplitPhase::Finalize.into();
        }),
        (Step::Bootstrap, |parent| parent.split = None.into()),
    ] {
        let (cluster, controller, split) = idle_in(SplitPhase::CatchUp).await;
        cluster.change(change).await;
        let expected = [SHARD, LEFT, RIGHT].map(|id| cluster.find(id));
        let expected = futures_util::future::join_all(expected).await;
        let error = controller.store_step(&split, step).await.unwrap_err();
        assert!(matches!(error, CoordinatorError::SplitOutdated), "{error}");
        let stored = [SHARD, LEFT, RIGHT].map(|id| cluster.find(id));
        assert_eq!(futures_util::future::join_all(stored).await, expected);
        controller.close().await;
    }
}

/// What others changed of the parent meanwhile, that the split doesn't depend on, stays as well.
#[compio::test]
async fn test_a_step_keeps_the_other_changes_of_the_parent() {
    let (cluster, controller, split) = idle_in(SplitPhase::CatchUp).await;
    cluster
        .change(|parent| parent.ensemble_caught_up = false)
        .await;
    let stored = controller.store_step(&split, Step::Cutover).await.unwrap();
    assert!(!stored.parent.ensemble_caught_up);
    assert_eq!(cluster.split().await, stored);
    assert_phase(&stored, SplitPhase::Cutover);
    controller.close().await;
}

/// Go's TestSplitControllerUpdateShardsMetaIfReturnsNamespaceStatusLoadError and
/// TestSplitControllerUpdatePhaseReturnsNamespaceStatusLoadError, and a store that fails.
#[compio::test]
async fn test_a_step_returns_the_error_of_the_metadata() {
    let (cluster, controller, split) = idle_in(SplitPhase::CatchUp).await;
    cluster.fail_loads(1).await;
    let error = controller.store_step(&split, Step::Cutover).await;
    assert!(error.unwrap_err().to_string().contains("load failure"));
    cluster.faults.stores.set(1);
    let error = controller.store_step(&split, Step::Cutover).await;
    assert!(error.unwrap_err().to_string().contains("store failure"));
    assert_eq!(cluster.split().await, split);
    controller.close().await;
}

/// A shard without a split, and one whose children are gone.
#[test]
fn test_split_of() {
    let split = split_in(SplitPhase::CatchUp);
    let mut namespace = NamespaceStatus {
        shards: split.children.iter().cloned().collect(),
        ..Default::default()
    };
    assert_eq!(split_of(&namespace, SHARD), None);
    namespace.shards.insert(SHARD, split.parent.clone());
    assert_eq!(split_of(&namespace, SHARD), Some(split));
    namespace.shards.remove(&LEFT);
    let left: Vec<_> = split_of(&namespace, SHARD).unwrap().children;
    assert_eq!(left.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [RIGHT]);
    namespace.shards.insert(SHARD, steady_shard(TERM, &PARENT));
    assert_eq!(split_of(&namespace, SHARD), None);
}

/// The parent and both children are in `phase`.
fn assert_phase(split: &Split, phase: SplitPhase) {
    let children = split.children.iter().map(|(_, child)| child);
    for shard in children.chain([&split.parent]) {
        assert_eq!(shard.split.phase, phase);
    }
}

fn child_leaders(split: &Split) -> Vec<&str> {
    let children = split.children.iter();
    children
        .map(|(_, child)| child.leader.name_or_default())
        .collect()
}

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

use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::{DataServerState, SplitMetadata, SplitPhase};
use oxia_proto::replication::DeleteShardResponse;

use super::*;
use crate::shard::tests::fixtures::*;

/// Runs an election in the turn of the test: the retries of one that fails wait for it.
async fn elect(controller: &Rc<TestController>) -> Result<String, CtlError> {
    let mut turn = controller.turn().await.unwrap();
    let leader = controller.elect(&mut turn, None, None).await?;
    Ok(leader.name_or_default().to_owned())
}

/// The members of the ensemble s1, s2, s3 answer the fence, and s2 leads.
fn elect_s2(cluster: &Cluster) {
    cluster.fences("s1", 5, 100);
    cluster.fences("s2", 5, 105);
    cluster.fences("s3", 5, 100);
    cluster.leads("s2");
}

/// The parent of a split in its catch-up, in the term 5.
fn splitting_shard() -> ShardMetadata {
    ShardMetadata {
        split: SplitMetadata {
            phase: SplitPhase::CatchUp.into(),
            child_shard_ids: vec![6, 7],
            split_point: 500,
            ..Default::default()
        }
        .into(),
        ..steady_shard(5, &["s1", "s2", "s3"])
    }
}

/// The cluster of that shard, whose children are there too.
async fn splitting_cluster() -> Cluster {
    let children = [(6, new_shard(&["s4"])), (7, new_shard(&["s5"]))];
    Cluster::with_shards([(SHARD, splitting_shard())].into_iter().chain(children)).await
}

#[compio::test]
async fn test_controller_elect_leader_returns_new_leader() {
    let cluster = Cluster::new(new_shard(&["s1"])).await;
    let controller = cluster.controller();
    cluster.fences("s1", 1, 0);
    cluster.leads("s1");

    assert_eq!(elect(&controller).await.unwrap(), "s1");
    assert_eq!(cluster.shard().await.leader.name_or_default(), "s1");
    assert_eq!(*cluster.owner.elected.borrow(), [SHARD]);
    cluster.expect_fence(&["s1"], 2).await;
    let request = cluster.get("s1").become_leader.expect(SHARD, 2).await;
    assert_eq!(request.replication_factor, 1);
    assert_eq!(request.namespace, NAMESPACE.as_bytes());
    controller.close().await;
}

/// A failed election is tried again later, from what is stored, until there is a leader.
#[compio::test]
async fn test_controller_elect_leader_queues_election_on_failure() {
    let cluster = Cluster::new(steady_shard(1, &["s1"])).await;
    let controller = cluster.steady_controller().await;
    cluster.misses_fence("s1");
    let error = elect(&controller).await.unwrap_err();
    assert!(error.to_string().contains("unreachable"), "{error}");

    cluster.misses_fence("s1");
    cluster.fences("s1", 1, 0);
    cluster.leads("s1");
    cluster.wait_for_leader("s1", 4).await;
    cluster.expect_fence(&["s1"], 2).await;
    cluster.expect_fence(&["s1"], 3).await;
    cluster.expect_fence(&["s1"], 4).await;
    // No other one comes
    oxia_rt::sleep(2 * cluster.periods.retry).await;
    assert!(!cluster.is_fenced("s1"));
    controller.close().await;
}

/// Two elections fail, and another change elects a leader before they are tried again: there is nothing left to
/// do.
#[compio::test]
async fn test_controller_elect_leader_retries_once() {
    let mut cluster = Cluster::new(steady_shard(1, &["s1"])).await;
    cluster.periods.retry = Duration::from_millis(30);
    let controller = cluster.steady_controller().await;
    cluster.misses_fence("s1");
    cluster.misses_fence("s1");
    elect(&controller).await.unwrap_err();
    elect(&controller).await.unwrap_err();
    cluster.fences("s1", 1, 0);
    cluster.leads("s1");
    elect(&controller).await.unwrap();

    oxia_rt::sleep(2 * cluster.periods.retry).await;
    assert_eq!(cluster.shard().await.term, 4);
    controller.close().await;
}

/// The documents are read before the new term is stored: a failed read takes no term.
#[compio::test]
async fn test_election_start_returns_metadata_load_error_before_new_term() {
    let cluster = Cluster::new(steady_shard(2, &["s1"])).await;
    let controller = cluster.steady_controller().await;
    cluster.fail_loads(1).await;
    let error = elect(&controller).await.unwrap_err();
    assert!(error.to_string().contains("load failure"), "{error}");
    controller.close().await;
    assert_eq!(cluster.shard().await.term, 2);
    assert!(!cluster.is_fenced("s1"));
}

/// No data server hears of a term that isn't stored.
#[compio::test]
async fn test_new_controller_does_not_fence_with_unpersisted_term() {
    let cluster = Cluster::new(new_shard(&["s1"])).await;
    let controller = cluster.controller();
    cluster.faults.stores.set(usize::MAX);
    let error = elect(&controller).await.unwrap_err();
    assert!(error.to_string().contains("store failure"), "{error}");
    oxia_rt::sleep(2 * cluster.periods.retry).await;
    controller.close().await;
    assert_eq!(cluster.shard().await.term, 1);
    assert!(!cluster.is_fenced("s1"));
}

#[compio::test]
async fn test_election_start_returns_leader_write_error() {
    let cluster = Cluster::new(steady_shard(2, &["s1"])).await;
    let controller = cluster.steady_controller().await;
    // The new term is stored, the new leader isn't
    cluster.faults.stores_before.set(1);
    cluster.faults.stores.set(1);
    cluster.fences("s1", 2, 0);
    let error = elect(&controller).await.unwrap_err();
    assert!(error.to_string().contains("store failure"), "{error}");
    let shard = cluster.shard().await;
    assert_eq!(shard.status, ShardStatus::Election);
    assert_eq!(shard.term, 3);
    assert!(!shard.leader.is_set());
    assert!(cluster.get("s1").become_leader.take_requests().is_empty());
    controller.close().await;
}

/// The leader is stored before it is told: if `BecomeLeader` fails, the next election starts from it.
#[compio::test]
async fn test_election_start_persists_leader_before_become_leader() {
    let cluster = Cluster::new(steady_shard(2, &["s1"])).await;
    let controller = cluster.steady_controller().await;
    cluster.fences("s1", 2, 0);
    cluster.get("s1").become_leader.answer(Err(unreachable()));
    let error = elect(&controller).await.unwrap_err();
    assert!(error.to_string().contains("unreachable"), "{error}");
    let shard = cluster.shard().await;
    assert_eq!(shard.status, ShardStatus::SteadyState);
    assert_eq!((shard.term, shard.leader.name_or_default()), (3, "s1"));
    assert!(cluster.owner.elected.borrow().is_empty());
    controller.close().await;
}

/// s1 and s2 end with the same entry. s2 is chosen, and doesn't get to lead, as it can't reach s3, whose log it has to
/// cut. The next election that chooses takes s1: the one before it had no quorum, and doesn't count. Once there is a
/// leader, the count starts again.
#[compio::test]
async fn test_election_takes_the_next_member_after_a_leader_that_failed_to_lead() {
    let cluster = Cluster::new(new_shard(&["s1", "s2", "s3"])).await;
    let fenced = |term| {
        cluster.fences("s1", term, 7);
        cluster.fences("s2", term, 7);
        cluster.fences("s3", 0, 9);
    };
    fenced(1);
    cluster.get("s2").become_leader.answer(Err(unreachable()));
    for name in ["s1", "s2", "s3"] {
        cluster.misses_fence(name);
    }
    fenced(1);
    cluster.leads("s1");
    let controller = cluster.controller();
    cluster.expect_leader("s2", 2, &["s1", "s3"]).await;
    cluster.expect_leader("s1", 4, &["s2", "s3"]).await;
    cluster.wait_for_leader("s1", 4).await;

    fenced(4);
    cluster.leads("s2");
    assert_eq!(elect(&controller).await.unwrap(), "s2");
    controller.close().await;
}

/// The leader gets the commit offsets that its followers told as they were fenced, and none for a follower
/// that predates them. It knows its followers by their internal addresses.
#[compio::test]
async fn test_election_become_leader_passes_the_commit_offsets_of_the_followers() {
    let cluster = Cluster::new(steady_shard(1, &["s1", "s2", "s3"])).await;
    let controller = cluster.steady_controller().await;
    for (name, offset, commit_offset) in [("s1", 10, Some(8)), ("s2", 9, Some(9)), ("s3", 7, None)]
    {
        let mut response = crate::rpc::tests::new_term_response(1, offset);
        response.commit_offset = commit_offset;
        cluster.get(name).new_term.answer(Ok(response));
    }
    cluster.leads("s1");
    assert_eq!(elect(&controller).await.unwrap(), "s1");
    let request = cluster.get("s1").become_leader.expect(SHARD, 2).await;
    let offsets = request
        .follower_maps
        .iter()
        .map(|(name, head)| (name.as_str(), head.offset));
    assert_eq!(
        offsets.collect::<Vec<_>>(),
        [("s2:8191", 9), ("s3:8191", 7)]
    );
    assert_eq!(
        request.follower_commit_offsets,
        [("s2:8191".to_owned(), 9)].into()
    );
    controller.close().await;
}

/// Another part of the coordinator changes the split of the shard while an election fences its members: the
/// election stores its outcome on top of that.
#[compio::test]
async fn test_controller_elect_leader_keeps_split_updates_while_fencing() {
    type Update = fn(&mut ShardMetadata);
    let updates: [Update; 2] = [
        |shard| shard.split.get_or_insert_default().phase = SplitPhase::Bootstrap.into(),
        |shard| shard.split = None.into(),
    ];
    for update in updates {
        let cluster = splitting_cluster().await;
        let controller = cluster.steady_controller().await;
        let updated = async {
            cluster.expect_fence(&["s1", "s2", "s3"], 6).await;
            cluster.change(update).await;
            elect_s2(&cluster);
        };
        let (leader, ()) = futures_util::join!(elect(&controller), updated);
        assert_eq!(leader.unwrap(), "s2");
        let mut expected = ShardMetadata {
            term: 6,
            leader: server("s2").into(),
            ensemble_caught_up: false,
            ..splitting_shard()
        };
        update(&mut expected);
        assert_eq!(cluster.shard().await, expected);
        controller.close().await;
    }
}

/// The split is given up between two tries of an election: the next one starts from what is stored by then.
#[compio::test]
async fn test_controller_elect_leader_keeps_split_updates_between_attempts() {
    let cluster = splitting_cluster().await;
    let controller = cluster.steady_controller().await;
    for name in ["s1", "s2", "s3"] {
        cluster.misses_fence(name);
    }
    elect(&controller).await.unwrap_err();
    cluster.change(|shard| shard.split = None.into()).await;
    elect_s2(&cluster);
    let shard = cluster.wait_for_leader("s2", 7).await;
    assert!(!shard.split.is_set());
    controller.close().await;
}

/// The namespace is deleted while an election fences the members: the election doesn't bring the shard back.
#[compio::test]
async fn test_controller_elect_leader_keeps_deleting_status() {
    let cluster = Cluster::new(steady_shard(5, &["s1", "s2", "s3"])).await;
    let controller = cluster.steady_controller().await;
    let deleted = async {
        cluster.expect_fence(&["s1", "s2", "s3"], 6).await;
        cluster
            .metadata
            .delete_namespace_status(NAMESPACE)
            .await
            .unwrap();
        elect_s2(&cluster);
    };
    let (leader, ()) = futures_util::join!(elect(&controller), deleted);
    assert_eq!(leader.unwrap(), "s2");
    let shard = cluster.shard().await;
    assert_eq!(shard.status, ShardStatus::Deleting);
    assert_eq!((shard.term, shard.leader.name_or_default()), (6, "s2"));

    // No other election starts
    let error = elect(&controller).await.unwrap_err();
    assert!(matches!(error, CtlError::ShardNotElectable(_)), "{error}");
    assert_eq!(cluster.shard().await.term, 6);
    controller.close().await;
}

/// `from`, ahead of every member of the ensemble, undoes the change: the ensemble is the one before it
/// again, and `to` is deleted.
#[compio::test]
async fn test_election_start_restores_removed_data_server_ahead() {
    let cluster = Cluster::new(steady_shard(2, &["s1", "s2", "s3"])).await;
    let controller = cluster.steady_controller().await;
    cluster.misses_fence("s1");
    cluster.fences("s2", 2, 5);
    cluster.fences("s3", 2, 4);
    cluster.fences("s4", -1, -1);
    cluster.leads("s2");
    let mut turn = controller.turn().await.unwrap();
    let change = change("s2", "s4");
    let leader = controller
        .elect(&mut turn, Some(&change), None)
        .await
        .unwrap();
    drop(turn);
    assert_eq!(leader, server("s2"));
    controller.close().await;
    let shard = cluster.shard().await;
    assert_eq!(names(&shard.ensemble), ["s1", "s3", "s2"]);
    assert!(!shard.ensemble_change.is_set());
    assert_eq!(names(&shard.pending_delete_shard_nodes), ["s4"]);
}

/// A change takes the data server that it adds out of the pending deletions.
#[compio::test]
async fn test_election_prepare_if_change_ensemble_records_change() {
    let cluster = Cluster::new(ShardMetadata {
        pending_delete_shard_nodes: servers(&["s4", "s5"]),
        ..steady_shard(2, &["s1", "s2", "s3"])
    })
    .await;
    let controller = cluster.steady_controller().await;
    for name in ["s1", "s2", "s3"] {
        cluster.fences(name, 2, 5);
    }
    cluster.fences("s4", -1, -1);
    cluster.leads("s1");
    let mut turn = controller.turn().await.unwrap();
    let change = change("s3", "s4");
    controller
        .elect(&mut turn, Some(&change), Some("s1"))
        .await
        .unwrap();
    drop(turn);
    controller.close().await;
    let shard = cluster.shard().await;
    assert_eq!(names(&shard.ensemble), ["s1", "s2", "s4"]);
    assert_eq!(*shard.ensemble_change, change);
    assert_eq!(names(&shard.pending_delete_shard_nodes), ["s5"]);
}

/// This coordinator is paused while it elects. Another one takes over, and elects in the next term. Before the
/// first one hears that it lost its Lease, it reads the status of the other one, and then its own leader
/// comes: it leaves the leader and the ensemble of the other one as they are.
#[compio::test]
async fn test_election_store_leader_keeps_the_leader_of_another_coordinator() {
    let paused = Cluster::new(steady_shard(5, &["s1", "s2", "s3"])).await;
    paused.faults.is_deaf.set(true);
    let controller = paused.steady_controller().await;
    let taken_over = async {
        paused.expect_fence(&["s1", "s2", "s3"], 6).await;
        // The answers to the first one come later
        let other = paused.take_over().await;
        let shard = steady_shard(7, &["s3", "s2", "s4"]);
        other.change(|stored| stored.clone_from(&shard)).await;

        // A store that doesn't go through: the next change reads the status again
        paused.faults.stores.set(1);
        let state = DataServerState::DATA_SERVER_STATE_RUNNING.into();
        let changed = paused.metadata.patch_data_server_status("s1", |status| {
            status.state = state;
            Outcome::Changed(())
        });
        changed.await.unwrap_err();
        elect_s2(&paused);
        (other, shard)
    };
    let (error, (other, shard)) = futures_util::join!(elect(&controller), taken_over);
    let error = error.unwrap_err();
    assert!(
        matches!(error, CtlError::TermOutdated { term: 6, stored: 7 }),
        "{error}"
    );
    controller.close().await;
    assert_eq!(other.shard().await, shard);
    assert!(paused.get("s2").become_leader.take_requests().is_empty());
}

/// What a coordinator leaves as it dies between the store of the leader and its `BecomeLeader`, in a change of the
/// ensemble: the next one elects, with the member that the change removes in the fence, as only that one
/// may have the last entries.
#[compio::test]
async fn test_election_continues_after_the_coordinator_dies_before_become_leader() {
    let cluster = Cluster::new(steady_shard(5, &["s1", "s2", "s3"])).await;
    let controller = cluster.steady_controller().await;
    let died = async {
        cluster.fences("s1", 5, 9);
        cluster.fences("s2", 5, 8);
        cluster.fences("s3", 5, 7);
        cluster.fences("s4", -1, -1);
        cluster.expect_leader("s1", 6, &["s3", "s4"]).await;
        controller.close().await;
    };
    let (error, ()) = futures_util::join!(controller.change_ensemble("s2", "s4"), died);
    assert!(matches!(error, Err(CtlError::ShardClosed)), "{error:?}");
    let left = cluster.shard().await;
    assert_eq!(
        (left.status, left.term),
        (ShardStatus::SteadyState.into(), 6)
    );
    assert_eq!(left.leader.name_or_default(), "s1");
    assert_eq!(*left.ensemble_change, change("s2", "s4"));

    // s1 is gone too: only s2 has the entry 8
    for name in ["s1", "s2", "s3", "s4"] {
        cluster.get(name).new_term.take_requests();
    }
    let next = cluster.take_over().await;
    cluster.misses_fence("s1");
    cluster.fences("s2", 5, 8);
    cluster.fences("s3", 5, 7);
    cluster.fences("s4", -1, -1);
    cluster.leads("s2");
    let controller = next.controller();
    cluster.expect_fence(&["s1", "s2", "s3", "s4"], 7).await;
    cluster.expect_leader("s2", 7, &["s3"]).await;
    let shard = next.wait_for_leader("s2", 7).await;
    assert_eq!(names(&shard.ensemble), ["s1", "s3", "s2"]);
    assert!(!shard.ensemble_change.is_set());
    assert_eq!(names(&shard.pending_delete_shard_nodes), ["s4"]);
    controller.close().await;
}

/// The deletion of the namespace comes at each step of an election: the shard is deleted from its members, the
/// status goes, and no later term brings it back.
#[compio::test]
async fn test_election_gives_way_to_the_deletion_of_the_shard() {
    const STEPS: [&str; 4] = ["before", "fence", "become leader", "elected"];
    for (step, name) in STEPS.iter().enumerate() {
        let cluster = Cluster::new(new_shard(&["s1", "s2"])).await;
        let leader = cluster.get("s1");
        let held = controller_held_at(&cluster, step).await;
        cluster
            .metadata
            .delete_namespace_status(NAMESPACE)
            .await
            .unwrap();
        held.delete();
        for name in ["s1", "s2"] {
            let deleted = Ok(DeleteShardResponse::default());
            cluster.get(name).delete_shard.answer(deleted);
        }
        // The election goes on, and s1 is ahead
        cluster.fences("s1", 1, 1);
        cluster.fences("s2", 1, 0);
        cluster.leads("s1");
        eventually(|| *cluster.owner.deleted.borrow() == [SHARD]).await;
        assert_eq!(cluster.find(SHARD).await, None, "{name}");
        let last = leader.calls().last().cloned().unwrap();
        assert!(last.starts_with("DeleteShard"), "{name}: {last}");
        // A late notice starts nothing
        held.data_server_failed("s1");
        held.refresh();
        settled(&held).await;
        assert_eq!(leader.calls().last(), Some(&last), "{name}");
        held.close().await;
    }
}

/// A controller whose first election waits at `step`.
async fn controller_held_at(cluster: &Cluster, step: usize) -> Rc<TestController> {
    let controller = cluster.controller();
    if step == 0 {
        return controller;
    }
    cluster.expect_fence(&["s1", "s2"], 2).await;
    if step == 1 {
        return controller;
    }
    cluster.fences("s1", 1, 0);
    cluster.fences("s2", 1, -1);
    cluster.expect_leader("s1", 2, &["s2"]).await;
    if step == 3 {
        cluster.leads("s1");
        eventually(|| !cluster.owner.elected.borrow().is_empty()).await;
    }
    controller
}

/// A data server refuses the fence as it waits for its handshake: the election is tried again, and says so
/// at a lower level only.
#[compio::test]
async fn test_election_waits_for_the_data_servers_to_be_initialized() {
    let cluster = Cluster::new(new_shard(&["s1"])).await;
    let controller = cluster.controller();
    let refused = ProtocolError::NotInitialized;
    cluster.get("s1").new_term.answer(Err(refused.into()));
    let error = elect(&controller).await.unwrap_err();
    assert!(error.is_not_initialized(), "{error}");
    controller.close().await;
}

#[test]
fn test_add_data_server_skips_the_same_data_server() {
    let mut shard = ShardMetadata::default();
    let moved = DataServerIdentity {
        public: "s1-new:9091".to_owned(),
        internal: "s1-new:8191".to_owned(),
        ..server("s1")
    };
    for data_server in [server("s1"), moved, server("s2")] {
        add_pending_deletion(&mut shard, Some(&data_server));
    }
    add_pending_deletion(&mut shard, None);
    assert_eq!(shard.pending_delete_shard_nodes, servers(&["s1", "s2"]));
}

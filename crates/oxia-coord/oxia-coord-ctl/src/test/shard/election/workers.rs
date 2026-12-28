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

use oxia_proto::io::oxia::proto::v1::{ShardMetadata, ShardStatus};
use oxia_proto::replication::{Feature, ServingStatus};

use super::*;
use crate::rpc::tests::{get_status_response, new_term_response};
use crate::shard::tests::fixtures::*;

/// A wait for `followers` to commit the entry 10, in the term 2.
fn catch_up(followers: &[&str]) -> CatchUp {
    CatchUp {
        term: 2,
        offset: 10,
        followers: servers(followers),
        has_change: false,
        has_quorum_caught_up: Rc::default(),
    }
}

fn new_term(term: i64) -> NewTermRequest {
    NewTermRequest {
        shard: SHARD,
        term,
        ..Default::default()
    }
}

/// A follower that the leader hasn't added yet, that is behind, or that can't be reached, is asked again until
/// it has caught up.
#[compio::test]
async fn test_election_ensure_ensemble_caught_up_retries_until_caught_up() {
    let cluster = Cluster::new(steady_shard(2, &["s1", "s2"])).await;
    cluster
        .change(|shard| shard.ensemble_caught_up = false)
        .await;
    let controller = cluster.controller();
    let turn = controller.turn().await.unwrap();
    let status = &cluster.get("s2").get_status;
    status.answer(Err(ProtocolError::NodeIsNotMember.into()));
    status.answer(Err(unreachable()));
    // Its head entry may be of a diverging log: only the committed ones count
    status.answer(Ok(get_status_response(2, ServingStatus::FOLLOWER, 10, 9)));
    status.answer(Ok(get_status_response(2, ServingStatus::FOLLOWER, 10, 10)));

    let wait = catch_up(&["s2"]);
    let has_quorum = Rc::clone(&wait.has_quorum_caught_up);
    controller.wait_for_catch_up(wait).await;
    assert!(has_quorum.get());
    assert_eq!(status.take_requests().len(), 4);
    assert!(cluster.shard().await.ensemble_caught_up);
    drop(turn);
    controller.close().await;
}

/// A majority of the ensemble, the leader included, has caught up without a dead follower, for which the wait
/// goes on: the ensemble never has.
#[compio::test]
async fn test_election_ensure_ensemble_caught_up_waits_for_every_follower() {
    let cluster = Cluster::new(steady_shard(2, &["s1", "s2", "s3"])).await;
    cluster
        .change(|shard| shard.ensemble_caught_up = false)
        .await;
    let controller = cluster.controller();
    let turn = controller.turn().await.unwrap();
    cluster.follows("s2", 2, 10);
    cluster.get("s3").hang();

    let wait = catch_up(&["s2", "s3"]);
    let has_quorum = Rc::clone(&wait.has_quorum_caught_up);
    let waiting = oxia_rt::timeout(
        Duration::from_millis(30),
        controller.wait_for_catch_up(wait),
    );
    assert!(waiting.await.is_err());
    assert!(has_quorum.get());
    assert_eq!(cluster.get("s3").get_status.take_requests().len(), 1);
    assert!(!cluster.shard().await.ensemble_caught_up);
    drop(turn);
    controller.close().await;
}

/// A new term says that the ensemble hasn't caught up. Once every follower has, and not a majority, that is
/// stored.
#[compio::test]
async fn test_election_start_resets_ensemble_caught_up() {
    let cluster = Cluster::new(steady_shard(2, &["s1", "s2", "s3"])).await;
    let controller = cluster.controller();
    cluster.fences("s1", 2, 5);
    cluster.fences("s2", 2, 4);
    cluster.fences("s3", 2, 3);
    cluster.leads("s1");
    let mut turn = controller.turn().await.unwrap();
    controller.elect(&mut turn, None, None).await.unwrap();
    let term = turn.term.as_ref().unwrap();
    assert!(!cluster.shard().await.ensemble_caught_up);
    assert!(!term.has_quorum_caught_up());

    cluster.follows("s2", 3, 5);
    cluster.follows("s3", 3, 4);
    eventually(|| term.has_quorum_caught_up()).await;
    assert!(!cluster.shard().await.ensemble_caught_up);

    cluster.follows("s3", 3, 5);
    cluster.wait_for(|shard| shard.ensemble_caught_up).await;
    drop(turn);
    controller.close().await;
}

/// The change stays pending until a majority of the ensemble has caught up, which a dead follower doesn't hold
/// up. A term that ended finishes nothing.
#[compio::test]
async fn test_election_start_keeps_change_pending() {
    for has_caught_up in [true, false] {
        let cluster = Cluster::new(steady_shard(2, &["s1", "s2", "s3"])).await;
        let controller = cluster.controller();
        cluster.fences("s1", 2, 5);
        cluster.fences("s2", 2, 5);
        cluster.fences("s3", 2, 4);
        cluster.fences("s4", -1, -1);
        cluster.leads("s1");
        let mut turn = controller.turn().await.unwrap();
        let pending = change("s2", "s4");
        let leader = controller.elect(&mut turn, Some(&pending), None).await;
        // The ensemble wins the tie
        assert_eq!(leader.unwrap(), server("s1"));
        assert_eq!(*cluster.shard().await.ensemble_change, pending);

        if has_caught_up {
            cluster.follows("s3", 3, 5);
            let shard = cluster
                .wait_for(|shard| !shard.ensemble_change.is_set())
                .await;
            assert!(turn.term.as_ref().unwrap().has_quorum_caught_up());
            assert_eq!(names(&shard.ensemble), ["s1", "s3", "s4"]);
            assert_eq!(names(&shard.pending_delete_shard_nodes), ["s2"]);
            assert!(!shard.ensemble_caught_up, "s4 is dead");
        } else {
            cluster.get("s3").get_status.expect(SHARD, 0).await;
            turn.term.take().unwrap().close().await;
            cluster.follows("s3", 3, 5);
            oxia_rt::sleep(Duration::from_millis(5)).await;
            assert_eq!(*cluster.shard().await.ensemble_change, pending);
        }
        drop(turn);
        controller.close().await;
    }
}

/// The catch-up of a majority finishes the change, and that of every member is stored too, once, if the shard
/// is still in the term.
#[compio::test]
async fn test_election_tick() {
    let shard = |term: i64, has_change: bool, ensemble_caught_up: bool| ShardMetadata {
        ensemble_change: has_change.then(|| change("s2", "s4")).into(),
        ensemble_caught_up,
        ..steady_shard(term, &["s1", "s4"])
    };
    let finished = |ensemble_caught_up: bool| ShardMetadata {
        pending_delete_shard_nodes: servers(&["s2"]),
        ..shard(3, false, ensemble_caught_up)
    };
    let cases = [
        (
            "majority caught up",
            shard(3, true, false),
            false,
            finished(false),
        ),
        (
            "later term",
            shard(4, true, false),
            false,
            shard(4, true, false),
        ),
        (
            "already finished",
            shard(3, false, false),
            false,
            shard(3, false, false),
        ),
        (
            "ensemble caught up",
            shard(3, false, false),
            true,
            shard(3, false, true),
        ),
        (
            "ensemble caught up with a change",
            shard(3, true, false),
            true,
            finished(true),
        ),
        (
            "ensemble caught up in a later term",
            shard(4, false, false),
            true,
            shard(4, false, false),
        ),
    ];
    for (name, stored, has_ensemble, expected) in cases {
        let cluster = Cluster::new(stored).await;
        let controller = cluster.controller();
        let turn = controller.turn().await.unwrap();
        controller.store_catch_up(3, has_ensemble).await;
        assert_eq!(cluster.shard().await, expected, "{name}");
        drop(turn);
        controller.close().await;
    }
}

/// A store that fails is tried again. Nothing is left to store of a shard that is gone.
#[compio::test]
async fn test_controller_run_retries_failed_election_tick() {
    let cluster = Cluster::new(ShardMetadata {
        ensemble_change: change("s3", "s2").into(),
        ..steady_shard(3, &["s1", "s2"])
    })
    .await;
    let controller = cluster.controller();
    let turn = controller.turn().await.unwrap();
    cluster.faults.stores.set(2);
    controller.store_catch_up(3, false).await;
    assert_eq!(cluster.faults.stores.get(), 0);
    let shard = cluster.shard().await;
    assert!(!shard.ensemble_change.is_set());
    assert_eq!(names(&shard.pending_delete_shard_nodes), ["s3"]);

    cluster
        .metadata
        .delete_shard_status(NAMESPACE, SHARD)
        .await
        .unwrap();
    controller.store_catch_up(3, true).await;
    assert_eq!(cluster.find(SHARD).await, None);
    drop(turn);
    controller.close().await;
}

/// The leader gets the head entry of a member that joins late, the commit offset that it told as it was
/// fenced, if any, and the features that it supports.
#[compio::test]
async fn test_election_fence_new_term_and_add_follower_passes_the_commit_offset() {
    let cluster = Cluster::with_shards([]).await;
    let controller = cluster.controller();
    let checksum = [Feature::FEATURE_DB_CHECKSUM];
    cluster.owner.supports("s2", &checksum);
    for commit_offset in [Some(2), None] {
        let mut response = new_term_response(1, 3);
        response.commit_offset = commit_offset;
        cluster.get("s2").new_term.answer(Ok(response));
        cluster
            .get("s1")
            .add_follower
            .answer(Ok(Default::default()));
        let (request, leader, member) = (new_term(2), server("s1"), server("s2"));
        let added = controller.add_late_member(&request, &leader, &member).await;
        added.unwrap();
        let added = cluster.get("s1").add_follower.expect(SHARD, 2).await;
        assert_eq!(added.follower_name, b"s2:8191");
        assert_eq!(added.follower_head_entry_id.offset, 3);
        assert_eq!(added.follower_commit_offset, commit_offset);
        assert_eq!(added.follower_features.supported, features(&checksum));
        assert!(!added.observer);
    }
    controller.close().await;
}

#[compio::test]
async fn test_election_fence_new_term_and_add_follower_returns_add_follower_error() {
    let cluster = Cluster::with_shards([]).await;
    let controller = cluster.controller();
    cluster.fences("s2", 1, 3);
    cluster.get("s1").add_follower.answer(Err(unreachable()));
    let (request, leader, member) = (new_term(2), server("s1"), server("s2"));
    let added = controller.add_late_member(&request, &leader, &member).await;
    let error = added.unwrap_err().to_string();
    assert!(error.contains("unreachable"), "{error}");
    controller.close().await;
}

/// A member that refuses the term is in a later one: the worker gives up.
#[compio::test]
async fn test_election_fencing_failed_followers_stops_on_invalid_term() {
    let cluster = Cluster::with_shards([]).await;
    let controller = cluster.controller();
    cluster.misses_fence("s2");
    let refused = ProtocolError::InvalidTerm;
    cluster.get("s2").new_term.answer(Err(refused.into()));
    controller
        .fence_late_member(&new_term(2), &server("s1"), &server("s2"))
        .await;
    assert_eq!(cluster.get("s2").new_term.take_requests().len(), 2);
    assert!(cluster.get("s1").add_follower.take_requests().is_empty());
    controller.close().await;
}

/// A member that misses the election is asked for the term until it recovers, then the leader adds it.
#[compio::test]
async fn test_new_controller_sends_new_term_to_follower_until_it_recovers() {
    let cluster = Cluster::new(new_shard(&["s1", "s2", "s3"])).await;
    cluster.fences("s1", 1, 0);
    cluster.fences("s2", 1, -1);
    cluster.misses_fence("s3");
    cluster.leads("s1");
    let controller = cluster.controller();
    cluster.expect_leader("s1", 2, &["s2"]).await;
    cluster.expect_fence(&["s3"], 2).await;

    cluster.misses_fence("s3");
    cluster.expect_fence(&["s3"], 2).await;
    cluster.fences("s3", 1, -1);
    cluster.expect_fence(&["s3"], 2).await;
    cluster
        .get("s1")
        .add_follower
        .answer(Ok(Default::default()));
    cluster.get("s1").add_follower.expect(SHARD, 2).await;
    let shard = cluster.wait_for_leader("s1", 2).await;
    assert_eq!(shard.status, ShardStatus::SteadyState);
    controller.close().await;
    assert!(!cluster.is_fenced("s3"));
}

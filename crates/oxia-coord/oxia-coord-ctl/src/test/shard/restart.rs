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

use oxia_error::Status;

use super::*;
use crate::shard::tests::fixtures::*;

const ENSEMBLE: [&str; 3] = ["s1", "s2", "s3"];

/// The leader doesn't lead the term that is stored: a new one is elected, which can be the same data server.
#[compio::test]
async fn test_controller_maybe_restarted_elects_new_leader_when_leader_does_not_lead() {
    type Answer = fn(&Cluster);
    let answers: [(&str, Answer); 3] = [
        ("not a member", |cluster| {
            let refused = Err(ProtocolError::NodeIsNotMember.into());
            cluster.get("s1").get_status.answer(refused);
        }),
        ("leads another term", |cluster| {
            cluster.answers_status("s1", 0, ServingStatus::LEADER, 0);
        }),
        ("follows", |cluster| cluster.follows("s1", 1, 0)),
    ];
    for (name, answer) in answers {
        let cluster = Cluster::new(steady_shard(1, &ENSEMBLE)).await;
        let controller = cluster.steady_controller().await;
        answer(&cluster);
        cluster.fences("s1", 1, 0);
        cluster.fences("s2", 1, -1);
        cluster.fences("s3", 1, -1);
        cluster.leads("s1");
        controller.data_server_maybe_restarted("s1");
        cluster.get("s1").get_status.expect(SHARD, 0).await;
        cluster.expect_fence(&ENSEMBLE, 2).await;
        cluster.expect_leader("s1", 2, &["s2", "s3"]).await;
        let shard = cluster.wait_for_leader("s1", 2).await;
        assert_eq!(shard.term, 2, "{name}");
        controller.close().await;
    }
}

#[compio::test]
async fn test_controller_maybe_restarted_keeps_leader_that_still_leads() {
    let cluster = Cluster::new(steady_shard(1, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    cluster.answers_status("s1", 1, ServingStatus::LEADER, 0);
    controller.data_server_maybe_restarted("s1");
    cluster.get("s1").get_status.expect(SHARD, 0).await;
    ends_without_election(&cluster, &controller).await;
}

#[compio::test]
async fn test_controller_maybe_restarted_ignores_data_server_that_does_not_lead() {
    let cluster = Cluster::new(steady_shard(1, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    controller.data_server_maybe_restarted("s2");
    ends_without_election(&cluster, &controller).await;
    for name in ENSEMBLE {
        assert!(cluster.get(name).get_status.take_requests().is_empty());
    }
}

/// The leader is asked again until it answers, and so is the status that can't be read at first.
#[compio::test]
async fn test_controller_maybe_restarted_retries_when_the_leader_does_not_answer() {
    let mut cluster = Cluster::new(steady_shard(1, &ENSEMBLE)).await;
    cluster.periods.status_timeout = Duration::from_millis(20);
    let controller = cluster.steady_controller().await;
    cluster.fail_loads(1).await;
    let failure = Status::unavailable("transport is closing");
    cluster.get("s1").get_status.answer(Err(failure));
    // Then the next one doesn't come in time
    controller.data_server_maybe_restarted("s1");
    for _ in 0..3 {
        cluster.get("s1").get_status.expect(SHARD, 0).await;
    }
    cluster.answers_status("s1", 1, ServingStatus::LEADER, 0);
    ends_without_election(&cluster, &controller).await;
}

/// The leader answers after another election: what it says is of a term before, and counts for nothing. The changes of
/// the shard don't wait for its answer.
#[compio::test]
async fn test_controller_maybe_restarted_keeps_the_leader_of_an_election_since() {
    let cluster = Cluster::new(steady_shard(1, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    controller.data_server_maybe_restarted("s1");
    cluster.get("s1").get_status.expect(SHARD, 0).await;

    cluster.misses_fence("s1");
    cluster.fences("s2", 1, 0);
    cluster.fences("s3", 1, 0);
    cluster.leads("s2");
    controller.transfer_leader("s2").await.unwrap();
    cluster.expect_fence(&ENSEMBLE, 2).await;
    cluster.answers_status("s1", 1, ServingStatus::FENCED, 0);
    settled(&controller).await;
    settled(&controller).await;
    controller.close().await;
    let shard = cluster.shard().await;
    assert_eq!((shard.term, shard.leader.name_or_default()), (2, "s2"));
}

/// A controller that closes gives the answer up, and the next try.
#[compio::test]
async fn test_controller_maybe_restarted_ends_with_the_controller() {
    for answer in [None, Some(Err(Status::unavailable("busy")))] {
        let mut cluster = Cluster::new(steady_shard(1, &ENSEMBLE)).await;
        cluster.periods.retry = Duration::from_secs(3600);
        cluster.periods.status_timeout = Duration::from_secs(3600);
        let controller = cluster.steady_controller().await;
        if let Some(answer) = answer {
            cluster.get("s1").get_status.answer(answer);
        }
        controller.data_server_maybe_restarted("s1");
        cluster.get("s1").get_status.expect(SHARD, 0).await;
        controller.close().await;
        controller.data_server_maybe_restarted("s1");
        assert_eq!(cluster.shard().await.term, 1);
    }
}

/// Waits until the checks have ended, and closes `controller`: it asked nobody for another term.
async fn ends_without_election(cluster: &Cluster, controller: &Rc<TestController>) {
    settled(controller).await;
    oxia_rt::sleep(Duration::from_millis(30)).await;
    controller.close().await;
    assert!(ENSEMBLE.iter().all(|name| !cluster.is_fenced(name)));
    assert_eq!(cluster.shard().await, steady_shard(1, &ENSEMBLE));
}

/// The shard is gone by the time that its leader answers: nobody is elected.
#[compio::test]
async fn test_controller_maybe_restarted_ends_once_the_shard_is_gone() {
    let cluster = Cluster::new(steady_shard(1, &ENSEMBLE)).await;
    let controller = cluster.steady_controller().await;
    controller.data_server_maybe_restarted("s1");
    cluster.get("s1").get_status.expect(SHARD, 0).await;
    let deleted = cluster.metadata.delete_shard_status(NAMESPACE, SHARD);
    deleted.await.unwrap();
    cluster.answers_status("s1", 1, ServingStatus::FENCED, 0);
    oxia_rt::sleep(Duration::from_millis(30)).await;
    controller.close().await;
    assert_eq!(cluster.find(SHARD).await, None);
    assert!(ENSEMBLE.iter().all(|name| !cluster.is_fenced(name)));
}

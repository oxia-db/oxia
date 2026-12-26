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

use std::cell::Cell;
use std::num::NonZeroUsize;

use compio_sim::net::{self, Group};
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::{PutResponse, Status as KvStatus};

use super::*;
use crate::join;

/// Long enough for a follower that nothing holds back.
const CATCH_UP: Duration = Duration::from_secs(5);

#[test]
fn test_wait_caught_up_reports_that_no_leader_is_elected() {
    crate::test(
        "test_wait_caught_up_reports_that_no_leader_is_elected",
        |_| async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            let coordinator = Coordinator::new(&cluster);
            let failures = wait_caught_up(&cluster, &coordinator, CATCH_UP).await;
            assert_eq!(failures, Err(vec!["no leader is elected".to_owned()]));
        },
    );
}

#[test]
fn test_wait_caught_up_reports_a_leader_of_another_term() {
    crate::test(
        "test_wait_caught_up_reports_a_leader_of_another_term",
        |_| async {
            let cluster = started_cluster().await;
            let coordinator = Coordinator::new(&cluster);
            let leader = coordinator.elect().await.unwrap();
            // Its first term is that of `coordinator`, its second one a new term
            let other = Coordinator::new(&cluster);
            let _ = other.elect().await;
            other.elect().await.unwrap();

            let failures = wait_caught_up(&cluster, &coordinator, CATCH_UP).await;
            let expected = format!("leader {leader} doesn't lead term 1");
            assert_eq!(failures, Err(vec![expected]));
        },
    );
}

#[test]
fn test_wait_caught_up_reports_a_leader_that_does_not_answer() {
    crate::test(
        "test_wait_caught_up_reports_a_leader_that_does_not_answer",
        |_| async {
            let cluster = started_cluster().await;
            let coordinator = Coordinator::new(&cluster);
            let leader = coordinator.elect().await.unwrap();
            cluster.crash(leader);

            let failures = wait_caught_up(&cluster, &coordinator, CATCH_UP).await;
            assert_one_starts_with(
                &failures.unwrap_err(),
                &format!("leader {leader} answers status Unavailable "),
            );
        },
    );
}

#[test]
fn test_wait_caught_up_reports_a_follower_past_the_head_of_the_leader() {
    crate::test(
        "test_wait_caught_up_reports_a_follower_past_the_head_of_the_leader",
        |_| async move {
            let cluster = started_cluster().await;
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let old = coordinator.elect().await.unwrap();
            let old_machine = cluster.machine(old);
            // The old leader appends entries that no follower gets: more than
            // the one that a leader may append as its term starts
            for i in (0..cluster.len()).filter(|i| *i != old) {
                net::partition(old_machine, cluster.machine(i));
            }
            for key in ["a", "b", "c"] {
                let put = client.write(old, key, b"1");
                assert!(oxia_rt::timeout(CATCH_UP, put).await.is_err());
            }

            // The others elect a leader without it, which has none of them
            net::partition(Group::outside(), old_machine);
            let heal = async {
                oxia_rt::sleep(Duration::from_secs(1)).await;
                net::heal(Group::outside(), old_machine);
            };
            let (leader, ()) = join(coordinator.elect(), heal).await;
            let leader = leader.unwrap();
            assert_ne!(leader, old);
            let old_head = coordinator.status(old).await.unwrap().head_offset;
            let head = coordinator.status(leader).await.unwrap().head_offset;
            assert!(old_head > head, "{old_head} > {head}");

            let failures = wait_caught_up(&cluster, &coordinator, CATCH_UP).await;
            let expected =
                format!("follower {old} is at {old_head}, past the leader's head {head}");
            assert_eq!(failures, Err(vec![expected]));
        },
    );
}

#[test]
fn test_wait_caught_up_reports_a_follower_that_does_not_answer() {
    crate::test(
        "test_wait_caught_up_reports_a_follower_that_does_not_answer",
        |_| async {
            let cluster = started_cluster().await;
            let coordinator = Coordinator::new(&cluster);
            let leader = coordinator.elect().await.unwrap();
            let follower = (leader + 1) % cluster.len();
            net::partition(Group::outside(), cluster.machine(follower));

            // Longer than the timeout of the calls of the coordinator
            let catch_up = Duration::from_secs(60);
            let failures = wait_caught_up(&cluster, &coordinator, catch_up).await;
            assert_one_starts_with(
                &failures.unwrap_err(),
                &format!("follower {follower} answers status "),
            );
        },
    );
}

#[test]
fn test_wait_caught_up_reports_a_follower_that_stays_behind() {
    crate::test(
        "test_wait_caught_up_reports_a_follower_that_stays_behind",
        |_| async {
            let cluster = started_cluster().await;
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let leader = coordinator.elect().await.unwrap();
            let follower = (leader + 1) % cluster.len();
            net::partition(cluster.machine(leader), cluster.machine(follower));
            let put = client.put(leader, "a", b"1").await;
            assert_eq!(put.unwrap(), KvStatus::OK);

            let failures = wait_caught_up(&cluster, &coordinator, CATCH_UP).await;
            let head = coordinator.status(leader).await.unwrap().head_offset;
            let expected =
                format!("follower {follower} is behind the leader's head {head} after 5s");
            assert_eq!(failures, Err(vec![expected]));
        },
    );
}

#[test]
fn test_check_history_reports_the_reads_that_fail_or_that_the_puts_do_not_allow() {
    crate::test(
        "test_check_history_reports_the_reads_that_fail_or_that_the_puts_do_not_allow",
        |_| async {
            let cluster = started_cluster().await;
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let leader = coordinator.elect().await.unwrap();
            let mut history = History::new();
            history.record("a", b"1", &client.write(leader, "a", b"1").await);
            assert!(check_history(&client, &history, leader).await.is_empty());

            // Acknowledged, as the history has it, but never made
            history.record("b", b"1", &Ok(PutResponse::default()));
            let lost = format!("\"b\": the acknowledged put 0 is lost, in {history:?}");
            assert_eq!(check_history(&client, &history, leader).await, [lost]);

            cluster.crash(leader);
            let failures = check_history(&client, &history, leader).await;
            assert_eq!(failures.len(), 2, "{failures:?}");
            for (failure, key) in failures.iter().zip(["a", "b"]) {
                let expected = format!("the final read of {key:?} fails with ");
                assert!(failure.starts_with(&expected), "{failure}");
            }
        },
    );
}

#[test]
fn test_check_history_reports_that_no_put_was_acknowledged() {
    crate::test(
        "test_check_history_reports_that_no_put_was_acknowledged",
        |_| async {
            let cluster = started_cluster().await;
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let leader = coordinator.elect().await.unwrap();
            let mut history = History::new();
            let failed = Err(Status::new(Code::Unavailable, "no answer"));
            history.record("a", b"1", &failed);

            let expected = format!("no put was acknowledged: {history:?}");
            assert_eq!(check_history(&client, &history, leader).await, [expected]);
        },
    );
}

#[test]
fn test_wait_until_ends_once_it_is_done_or_its_limit_passes() {
    crate::test(
        "test_wait_until_ends_once_it_is_done_or_its_limit_passes",
        |_| async {
            let asked = Cell::new(0);
            let done = async || {
                asked.set(asked.get() + 1);
                asked.get() == 5
            };
            assert_eq!(wait_until(CATCH_UP, "the fifth", done).await, Ok(()));
            let failure = wait_until(CATCH_UP, "nothing", async || false).await;
            assert_eq!(failure, Err("nothing: not within 5s".to_owned()));
        },
    );
}

#[test]
fn test_add_followers_reports_each_server_that_does_not_follow() {
    crate::test(
        "test_add_followers_reports_each_server_that_does_not_follow",
        |_| async {
            let cluster = started_cluster().await;
            let coordinator = Coordinator::new(&cluster);
            let failures = add_followers(&cluster, &coordinator, CATCH_UP).await;
            let failures = failures.unwrap_err();
            assert_eq!(failures.len(), 3, "{failures:?}");
            for (i, failure) in failures.iter().enumerate() {
                let expected = format!("server {i} doesn't follow: status FailedPrecondition ");
                assert!(failure.starts_with(&expected), "{failure}");
                assert!(failure.ends_with(": no leader"), "{failure}");
            }
            coordinator.elect().await.unwrap();
            let added = add_followers(&cluster, &coordinator, CATCH_UP).await;
            assert_eq!(added, Ok(()));
        },
    );
}

#[test]
fn test_check_members_reports_the_member_whose_records_differ() {
    crate::test(
        "test_check_members_reports_the_member_whose_records_differ",
        |_| async {
            // As many entries, of the same terms, but not the same ones
            let clusters = [started_cluster().await, started_cluster().await];
            let coordinators = clusters.each_ref().map(Coordinator::new);
            for ((cluster, coordinator), key) in clusters.iter().zip(&coordinators).zip(["a", "b"])
            {
                let leader = coordinator.elect_and_add_followers().await;
                let client = Client::new(cluster);
                client.write(leader, key, b"v").await.unwrap();
                let failures = check_members(cluster, coordinator, &client, CATCH_UP).await;
                assert!(failures.is_empty(), "{failures:?}");
            }

            let [cluster, other] = &clusters;
            cluster.close(2).await;
            other.close(2).await;
            cluster.disk(2).boot(&other.disk(2).image());
            cluster.start(2).await.unwrap();
            coordinators[0].elect_and_add_followers().await;
            let client = Client::new(cluster);
            let failures = check_members(cluster, &coordinators[0], &client, CATCH_UP).await;
            assert_one_starts_with(&failures, "server 2 holds 1 records, b@");
        },
    );
}

#[test]
fn test_check_members_reports_the_member_that_does_not_run() {
    crate::test(
        "test_check_members_reports_the_member_that_does_not_run",
        |_| async {
            let cluster = started_cluster().await;
            let coordinator = Coordinator::new(&cluster);
            coordinator.elect_and_add_followers().await;
            cluster.crash(2);
            let client = Client::new(&cluster);
            let failures = check_members(&cluster, &coordinator, &client, CATCH_UP).await;
            let expected = [
                "server 2 doesn't follow after 5s",
                "server 2 doesn't follow after 5s",
                "server 2 doesn't get to lead: Ok(0)",
            ];
            assert_eq!(failures, expected);
        },
    );
}

#[test]
fn test_check_members_reports_the_member_that_stays_behind() {
    crate::test(
        "test_check_members_reports_the_member_that_stays_behind",
        |_| async {
            let cluster = started_cluster().await;
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            assert_eq!(coordinator.elect_and_add_followers().await, 0);
            // It gets the entry once server 2 leads
            net::partition(cluster.machine(0), cluster.machine(1));
            client.write(0, "a", b"v").await.unwrap();

            let failures = check_members(&cluster, &coordinator, &client, CATCH_UP).await;
            let behind = "follower 1 is behind the leader's head ";
            let expected = [
                behind,
                behind,
                "server 1 doesn't get to lead: Ok(0)",
                behind,
            ];
            assert_eq!(failures.len(), expected.len(), "{failures:?}");
            for (failure, expected) in failures.iter().zip(expected) {
                assert!(failure.starts_with(expected), "{failures:?}");
            }
        },
    );
}

#[test]
fn test_check_members_reports_the_member_that_cannot_be_read() {
    crate::test(
        "test_check_members_reports_the_member_that_cannot_be_read",
        |_| async {
            let cluster = started_cluster().await;
            let coordinator = Coordinator::new(&cluster);
            let leader = coordinator.elect_and_add_followers().await;
            let written = Client::new(&cluster).write(leader, "a", b"v").await;
            written.unwrap();
            // Its servers don't run
            let stopped = Cluster::new(3, NonZeroUsize::MIN);
            let client = Client::new(&stopped);

            let failures = check_members(&cluster, &coordinator, &client, CATCH_UP).await;
            assert_eq!(failures.len(), 3, "{failures:?}");
            for (i, failure) in failures.iter().enumerate() {
                let expected = format!("the scan of server {i} fails with status Unavailable ");
                assert!(failure.starts_with(&expected), "{failure}");
            }
        },
    );
}

/// Three servers that run.
async fn started_cluster() -> Cluster {
    let cluster = Cluster::new(3, NonZeroUsize::MIN);
    for i in 0..cluster.len() {
        cluster.start(i).await.unwrap();
    }
    cluster
}

/// Asserts that `failures` is one failure, which starts with `expected`: the
/// rest is the message of a status, which the transport words.
fn assert_one_starts_with(failures: &[String], expected: &str) {
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert!(failures[0].starts_with(expected), "{failures:?}");
}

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

use std::future::poll_fn;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::task::Poll;
use std::time::{Duration, Instant};

use compio_sim::net::{self, Group};

use super::*;
use oxia_proto::io::oxia::proto::v1::Status as KvStatus;

use crate::Client;

#[test]
fn test_coordinator_elects_a_leader_that_keeps_the_writes_across_a_crash() {
    crate::test(
        "test_coordinator_elects_a_leader_that_keeps_the_writes_across_a_crash",
        || async {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).unwrap());
            for i in 0..cluster.len() {
                cluster.start(i).await.unwrap();
            }
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let leader = coordinator.elect().await.unwrap();
            assert!(coordinator.leader_serves().await);
            assert_eq!(client.put(leader, "a", b"1").await.unwrap(), KvStatus::OK);
            assert_eq!(client.get(leader, "a").await.unwrap(), Some(b"1".to_vec()));

            cluster.crash(leader);
            assert!(!coordinator.leader_serves().await);
            let next = coordinator.elect().await.unwrap();
            assert_ne!(next, leader);
            assert_eq!(client.get(next, "a").await.unwrap(), Some(b"1".to_vec()));
            cluster.start(leader).await.unwrap();
            // As Go's coordinator, which retries: its channel to the crashed
            // server fails fast for a while, as gRPC's does after refused dials
            while coordinator.add_follower(leader).await.is_err() {
                oxia_rt::sleep(Duration::from_millis(100)).await;
            }
            assert_eq!(client.put(next, "b", b"2").await.unwrap(), KvStatus::OK);
            while coordinator.status(leader).await.unwrap().status != ServingStatus::FOLLOWER {
                oxia_rt::sleep(Duration::from_millis(100)).await;
            }
            coordinator.add_follower(leader).await.unwrap();
            assert_eq!(coordinator.elected(), [(1, leader), (2, next)]);
            assert_eq!(coordinator.term(), 2);
            assert_eq!(coordinator.leader(), Some(next));
        },
    );
}

#[test]
fn test_coordinator_add_follower_rejoins_a_crashed_follower_with_its_log() {
    crate::test(
        "test_coordinator_add_follower_rejoins_a_crashed_follower_with_its_log",
        || async {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).unwrap());
            for i in 0..cluster.len() {
                cluster.start(i).await.unwrap();
            }
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let leader = coordinator.elect().await.unwrap();
            for key in ["a", "b", "c"] {
                assert_eq!(client.put(leader, key, b"v").await.unwrap(), KvStatus::OK);
            }
            // The leader writes entries of its own too, such as the one that enables the features
            let head = coordinator.status(leader).await.unwrap().head_offset;
            let follower = (leader + 1) % cluster.len();
            while coordinator.status(follower).await.unwrap().head_offset < head {
                oxia_rt::sleep(Duration::from_millis(100)).await;
            }
            cluster.crash(follower);
            cluster.start(follower).await.unwrap();
            // The channel to it fails fast for a while, after the dials refused while it was down
            coordinator
                .add_follower_with_retries(follower)
                .await
                .unwrap();
            let other = (leader + 2) % cluster.len();
            cluster.crash(other);

            let put = client.put(leader, "d", b"v");
            let put = oxia_rt::timeout(Duration::from_secs(60), put).await;
            assert_eq!(put.unwrap().unwrap(), KvStatus::OK);
            let status = coordinator.status(follower).await.unwrap();
            assert_eq!(status.status, ServingStatus::FOLLOWER);
            assert_eq!(status.head_offset, head + 1);
        },
    );
}

#[test]
fn test_coordinator_elect_fails_without_a_quorum() {
    crate::test("test_coordinator_elect_fails_without_a_quorum", || async {
        let cluster = Cluster::new(3, NonZeroUsize::MIN);
        let coordinator = Coordinator::new(&cluster);
        let status = coordinator.elect().await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(status.message(), "quorum not reached: 0 of 3");
        assert_eq!(coordinator.term(), 1);
        assert_eq!(coordinator.leader(), None);
    });
}

#[test]
fn test_coordinator_add_follower_needs_a_leader() {
    crate::test("test_coordinator_add_follower_needs_a_leader", || async {
        let cluster = Cluster::new(1, NonZeroUsize::MIN);
        let coordinator = Coordinator::new(&cluster);
        let status = coordinator.add_follower(0).await.unwrap_err();
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(!coordinator.leader_serves().await);
        assert_eq!(
            format!("{coordinator:?}"),
            "Coordinator { term: 0, leader: None, .. }"
        );
        let client = Client::new(&cluster);
        assert_eq!(format!("{client:?}"), "Client { .. }");
    });
}

#[test]
fn test_coordinator_elect_with_retries_waits_for_a_quorum() {
    crate::test(
        "test_coordinator_elect_with_retries_waits_for_a_quorum",
        || async {
            let cluster = Cluster::new(3, NonZeroUsize::MIN);
            cluster.start(0).await.unwrap();
            let coordinator = Coordinator::new(&cluster);
            let start_the_others = async {
                oxia_rt::sleep(Duration::from_millis(1500)).await;
                for i in 1..cluster.len() {
                    cluster.start(i).await.unwrap();
                }
            };
            let (leader, ()) = both(coordinator.elect_with_retries(), start_the_others).await;
            assert_eq!(coordinator.leader(), Some(leader));
            assert!(coordinator.term() > 1);
            assert!(coordinator.leader_serves().await);
        },
    );
}

/// What never goes through fails its seed, and doesn't hang: an election, and a server that never answers.
#[test]
#[should_panic(
    expected = "no leader within 600s, the election of term 601 gave status Unavailable (service unavailable): \
                quorum not reached: 0 of 3"
)]
fn test_coordinator_elect_with_retries_gives_up() {
    crate::test("test_coordinator_elect_with_retries_gives_up", || async {
        let cluster = Cluster::new(3, NonZeroUsize::MIN);
        Coordinator::new(&cluster).elect_with_retries().await;
    });
}

#[test]
fn test_coordinator_add_follower_with_retries_gives_up() {
    crate::test(
        "test_coordinator_add_follower_with_retries_gives_up",
        || async {
            let cluster = Cluster::new(3, NonZeroUsize::MIN);
            cluster.start_all().await.unwrap();
            let coordinator = Coordinator::new(&cluster);
            let leader = coordinator.elect().await.unwrap();
            let follower = (leader + 1) % cluster.len();
            cluster.crash(follower);
            let start = Instant::now();
            let added = coordinator.add_follower_with_retries(follower).await;
            assert_eq!(added.unwrap_err().code(), Code::Unavailable);
            assert!(start.elapsed() >= RETRY_LIMIT);
        },
    );
}

#[test]
fn test_coordinator_add_follower_with_retries_waits_for_the_follower_in_its_term() {
    crate::test(
        "test_coordinator_add_follower_with_retries_waits_for_the_follower_in_its_term",
        || async {
            let cluster = Cluster::new(3, NonZeroUsize::MIN);
            let coordinator = Coordinator::new(&cluster);
            let status = coordinator.add_follower_with_retries(0).await.unwrap_err();
            assert_eq!(status.code(), Code::FailedPrecondition);

            for i in 0..cluster.len() {
                cluster.start(i).await.unwrap();
            }
            let leader = coordinator.elect().await.unwrap();
            let follower = (leader + 1) % cluster.len();
            cluster.crash(follower);
            let restart = async {
                oxia_rt::sleep(Duration::from_millis(1500)).await;
                cluster.start(follower).await.unwrap();
            };
            let (added, ()) = both(coordinator.add_follower_with_retries(follower), restart).await;
            added.unwrap();

            let other = (leader + 2) % cluster.len();
            cluster.crash(other);
            let elect = async {
                oxia_rt::sleep(Duration::from_millis(1500)).await;
                coordinator.elect().await.unwrap();
            };
            let (added, ()) = both(coordinator.add_follower_with_retries(other), elect).await;
            let status = added.unwrap_err();
            assert_eq!(status.code(), Code::Aborted);
            assert_eq!(status.message(), "a new term started");
        },
    );
}

#[test]
fn test_coordinator_elect_pushes_the_assignments_until_each_server_takes_them() {
    crate::test(
        "test_coordinator_elect_pushes_the_assignments_until_each_server_takes_them",
        || async {
            let cluster = Cluster::new(3, NonZeroUsize::MIN);
            for i in 0..cluster.len() {
                cluster.start(i).await.unwrap();
            }
            let coordinator = Coordinator::new(&cluster);
            let cut = cluster.machine(2);
            net::partition(Group::outside(), cut);
            let heal = async {
                oxia_rt::sleep(Duration::from_secs(45)).await;
                net::heal(Group::outside(), cut);
            };
            let start = Instant::now();
            let elect = async {
                let leader = coordinator.elect().await;
                (leader, Instant::now())
            };
            let ((leader, elected_at), ()) = both(elect, heal).await;
            assert_ne!(leader.unwrap(), 2);
            // It pushed to the server cut off until the network healed
            assert!(elected_at - start >= Duration::from_secs(45));
            assert!(coordinator.leader_serves().await);
        },
    );
}

#[test]
fn test_coordinator_transfer_elects_the_server_unless_another_has_more() {
    crate::test(
        "test_coordinator_transfer_elects_the_server_unless_another_has_more",
        || async {
            let cluster = Cluster::new(3, NonZeroUsize::MIN);
            cluster.start_all().await.unwrap();
            let coordinator = Coordinator::new(&cluster);
            for to in [2, 1] {
                assert_eq!(coordinator.transfer(to).await.unwrap(), to);
            }
            // It misses an entry that the two others hold
            net::partition(cluster.machine(0), cluster.machine(1));
            let client = Client::new(&cluster);
            assert_eq!(client.put(1, "a", b"1").await.unwrap(), KvStatus::OK);
            assert_eq!(coordinator.transfer(0).await.unwrap(), 1);
        },
    );
}

#[test]
fn test_coordinator_successor_goes_on_from_the_same_term_and_leader() {
    crate::test(
        "test_coordinator_successor_goes_on_from_the_same_term_and_leader",
        || async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            cluster.start(0).await.unwrap();
            let coordinator = Coordinator::new(&cluster);
            coordinator.elect().await.unwrap();
            let successor = coordinator.successor();
            assert_eq!((successor.term(), successor.leader()), (1, Some(0)));
            assert!(successor.leader_serves().await);
            successor.elect().await.unwrap();
            assert_eq!((successor.term(), coordinator.term()), (2, 1));
            assert!(!coordinator.leader_serves().await);
        },
    );
}

#[test]
fn test_coordinator_delete_removes_the_shard_in_the_current_term() {
    crate::test(
        "test_coordinator_delete_removes_the_shard_in_the_current_term",
        || async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            cluster.start(0).await.unwrap();
            let coordinator = Coordinator::new(&cluster);
            coordinator.elect().await.unwrap();
            let before = Coordinator::new(&cluster);
            assert!(before.delete(0).await.is_err());
            assert!(coordinator.leader_serves().await);
            coordinator.delete(0).await.unwrap();
            assert!(coordinator.status(0).await.is_err());
        },
    );
}

/// Runs `a` and `b` together, and returns both of their outputs.
async fn both<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let (mut a, mut b) = (pin!(a), pin!(b));
    let (mut a_output, mut b_output) = (None, None);
    poll_fn(|cx| {
        if a_output.is_none()
            && let Poll::Ready(output) = a.as_mut().poll(cx)
        {
            a_output = Some(output);
        }
        if b_output.is_none()
            && let Poll::Ready(output) = b.as_mut().poll(cx)
        {
            b_output = Some(output);
        }
        if a_output.is_some() && b_output.is_some() {
            Poll::Ready((a_output.take().unwrap(), b_output.take().unwrap()))
        } else {
            Poll::Pending
        }
    })
    .await
}

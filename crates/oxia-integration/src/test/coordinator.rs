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

use std::num::NonZeroUsize;
use std::time::Duration;

use super::*;
use oxia_proto::io::oxia::proto::v1::Status as KvStatus;

use crate::Client;

#[test]
fn test_coordinator_elects_a_leader_that_keeps_the_writes_across_a_crash() {
    crate::test(|_| async {
        let cluster = Cluster::new(3, NonZeroUsize::new(2).unwrap());
        for i in 0..cluster.len() {
            cluster.start(i).await.unwrap();
        }
        let coordinator = Coordinator::new(&cluster);
        let client = Client::new(&cluster);
        let leader = coordinator.elect().await.unwrap();
        assert!(coordinator.leader_serves().await);
        assert_eq!(client.put(leader, "a", b"1").await, Ok(KvStatus::OK));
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
            cluster.runtime().sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(client.put(next, "b", b"2").await, Ok(KvStatus::OK));
        while coordinator.status(leader).await.unwrap().status != ServingStatus::FOLLOWER {
            cluster.runtime().sleep(Duration::from_millis(100)).await;
        }
        coordinator.add_follower(leader).await.unwrap();
        assert_eq!(coordinator.elected(), [(1, leader), (2, next)]);
        assert_eq!(coordinator.term(), 2);
        assert_eq!(coordinator.leader(), Some(next));
    });
}

#[test]
#[cfg_attr(
    compio_sim,
    ignore = "the WAL and shard store directories are created without syncing their parent directory, so a crash can lose them; un-skip once Oxia syncs the parent after creating them (see #2255)"
)]
fn test_coordinator_add_follower_rejoins_a_crashed_follower_with_its_log() {
    crate::test(|_| async {
        let cluster = Cluster::new(3, NonZeroUsize::new(2).unwrap());
        for i in 0..cluster.len() {
            cluster.start(i).await.unwrap();
        }
        let coordinator = Coordinator::new(&cluster);
        let client = Client::new(&cluster);
        let leader = coordinator.elect().await.unwrap();
        for key in ["a", "b", "c"] {
            assert_eq!(client.put(leader, key, b"v").await, Ok(KvStatus::OK));
        }
        let follower = (leader + 1) % cluster.len();
        while coordinator.status(follower).await.unwrap().head_offset < 2 {
            cluster.runtime().sleep(Duration::from_millis(100)).await;
        }
        cluster.crash(follower);
        cluster.start(follower).await.unwrap();
        coordinator.add_follower(follower).await.unwrap();
        let other = (leader + 2) % cluster.len();
        cluster.crash(other);

        let put = client.put(leader, "d", b"v");
        let put = cluster
            .runtime()
            .timeout(Duration::from_secs(60), put)
            .await;
        assert_eq!(put, Ok(Ok(KvStatus::OK)));
        let status = coordinator.status(follower).await.unwrap();
        assert_eq!(status.status, ServingStatus::FOLLOWER);
        assert_eq!(status.head_offset, 3);
    });
}

#[test]
fn test_coordinator_elect_fails_without_a_quorum() {
    crate::test(|_| async {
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
    crate::test(|_| async {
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

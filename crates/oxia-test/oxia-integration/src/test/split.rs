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

use std::iter::once;
use std::num::NonZeroUsize;
use std::time::Instant;

use compio_sim::net;
use oxia_error::ProtocolError;

use super::*;
use crate::{Client, join, wait_until};

const HALF: u32 = u32::MAX / 2;

#[test]
fn test_split_leaves_the_records_of_the_parent_to_its_children() {
    crate::test(
        "test_split_leaves_the_records_of_the_parent_to_its_children",
        |_| async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            cluster.start(0).await.unwrap();
            let parent = Coordinator::new(&cluster);
            parent.elect().await.unwrap();
            let client = Client::new(&cluster);
            for key in ["a", "b", "c", "d"] {
                client.write(0, key, b"v").await.unwrap();
            }

            let split = Split::new(&parent, [0..=HALF, HALF + 1..=u32::MAX]);
            split.run().await;
            assert_eq!((parent.term(), parent.leader()), (2, None));
            let deleted = parent.status(0).await.unwrap_err();
            let deleted = ProtocolError::from_status(&deleted);
            assert_eq!(deleted, Some(ProtocolError::NodeIsNotMember));
            let mut keys = Vec::new();
            for i in 0..2 {
                let child = split.child(i);
                assert_eq!(child.shard(), parent.shard() + 1 + i as i64);
                assert_eq!(child.elected(), [(2, 0)]);
                assert!(child.leader_serves().await);
                let scanned = Client::of_shard(&cluster, child.shard()).scan(0).await;
                keys.extend(scanned.unwrap().into_iter().filter_map(|record| record.key));
            }
            keys.sort();
            assert_eq!(keys, [b"a", b"b", b"c", b"d"]);
        },
    );
}

#[test]
fn test_split_starts_over_in_a_new_term_of_the_parent() {
    crate::test(
        "test_split_starts_over_in_a_new_term_of_the_parent",
        |_| async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            cluster.start(0).await.unwrap();
            let parent = Coordinator::new(&cluster);
            let split = Split::new(&parent, once(0..=u32::MAX));
            let status = split.bootstrap().await.unwrap_err();
            assert_eq!(status.code(), Code::FailedPrecondition);

            parent.elect().await.unwrap();
            Client::new(&cluster).write(0, "k", b"v").await.unwrap();
            split.bootstrap().await.unwrap();
            split.bootstrap().await.unwrap();
            assert_eq!(split.child(0).term(), 1);
            parent.elect().await.unwrap();
            for phase in [split.catch_up().await, split.cut_over().await] {
                let status = phase.unwrap_err();
                assert_eq!(status.code(), Code::Aborted);
                assert_eq!(status.message(), "the parent has a new term");
            }
            split.run().await;
            assert_eq!(split.child(0).elected(), [(3, 0)]);
            assert_eq!(
                format!("{split:?}"),
                "Split { parent: Coordinator { term: 3, leader: None, .. }, \
                 children: [Coordinator { term: 3, leader: Some(0), .. }], .. }"
            );
        },
    );
}

/// The parent's leader reaches the member on its own machine alone: the leader of
/// the child, which isn't a majority.
#[test]
fn test_split_waits_until_a_majority_of_each_child_applied_the_entries() {
    crate::test(
        "test_split_waits_until_a_majority_of_each_child_applied_the_entries",
        |_| async {
            let cluster = Cluster::new(3, NonZeroUsize::MIN);
            cluster.start_all().await.unwrap();
            let parent = Coordinator::new(&cluster);
            assert_eq!(parent.elect_and_add_followers().await, 0);
            let client = Client::new(&cluster);
            client.write(0, "a", b"v").await.unwrap();
            let split = Split::new(&parent, once(0..=u32::MAX));
            let cut_off = || {
                for i in 1..cluster.len() {
                    net::partition(cluster.machine(0), cluster.machine(i));
                }
            };
            let heal = async || {
                oxia_rt::sleep(CATCH_UP_ROUND * 3 / 2).await;
                net::heal_all();
            };

            cut_off();
            let start = Instant::now();
            let catch_up = async {
                split.bootstrap().await.unwrap();
                split.catch_up().await.unwrap();
                start.elapsed()
            };
            let (waited, ()) = join(catch_up, heal()).await;
            assert!(waited > CATCH_UP_ROUND, "{waited:?}");

            // The last entry of the parent waits for its followers too
            cut_off();
            let start = Instant::now();
            let head = parent.status(0).await.unwrap().head_offset;
            let cut_over = async {
                let appended = async || parent.status(0).await.unwrap().head_offset > head;
                let appended = wait_until(CATCH_UP_ROUND, "the entry", appended).await;
                appended.unwrap();
                split.cut_over().await.unwrap();
                start.elapsed()
            };
            let write = client.write(0, "b", b"v");
            let (waited, _) = join(cut_over, join(write, heal())).await;
            assert!(waited > CATCH_UP_ROUND, "{waited:?}");
            split.finalize().await.unwrap();
            let child = Client::of_shard(&cluster, split.child(0).shard());
            assert_eq!(child.scan(0).await.unwrap().len(), 2);
        },
    );
}

#[test]
fn test_split_finalize_goes_on_once_a_majority_answers() {
    crate::test(
        "test_split_finalize_goes_on_once_a_majority_answers",
        |_| async {
            let cluster = Cluster::new(1, NonZeroUsize::MIN);
            cluster.start(0).await.unwrap();
            let parent = Coordinator::new(&cluster);
            parent.elect().await.unwrap();
            let split = Split::new(&parent, once(0..=u32::MAX));
            split.bootstrap().await.unwrap();
            split.catch_up().await.unwrap();
            split.cut_over().await.unwrap();

            cluster.close(0).await;
            let status = split.finalize().await.unwrap_err();
            assert_eq!(status.code(), Code::Unavailable);
            assert_eq!(status.message(), "quorum not reached: 0 of 1");
            cluster.start(0).await.unwrap();
            retry(async || split.finalize().await).await;
            assert!(split.child(0).leader_serves().await);
            assert!(parent.status(0).await.is_err());
        },
    );
}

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

use oxia_error::ProtocolError;

use super::*;
use crate::Client;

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

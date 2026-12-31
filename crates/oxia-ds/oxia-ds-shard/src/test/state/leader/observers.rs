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

//! The tests of the observers.

use crate::{NewFollower, Observer, Role, ShardControl};
use oxia_async::CancellationToken;
use oxia_rpc::headers::{
    METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN,
};

use super::fixtures::simulate;
use super::followers::truncated_to;
use super::requests::{
    add_follower, add_observer, become_leader_request, become_leader_with, follower_head, new_term,
    remove_observer, write,
};
use crate::error::ShardError;
use crate::state::leader::tests::SHARD;
use oxia_ds_db::{INVALID_OFFSET, INVALID_TERM};

#[compio::test]
async fn test_leader_controller_add_observer_follower() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 5).await.unwrap();
        let request = become_leader_request(5, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]);
        become_leader_with(&lc, &request).await.unwrap();
        let invalid = (INVALID_TERM, INVALID_OFFSET);

        add_follower(&lc, 5, "f2", invalid, None).await.unwrap();
        // The replication factor has no room for another regular follower
        let err = add_follower(&lc, 5, "f3", invalid, None).await.unwrap_err();
        assert!(matches!(err, ShardError::AllFollowersAttached), "{err}");

        // But it has for an observer, once
        add_observer(&lc, 5, "observer-1", invalid, None)
            .await
            .unwrap();
        add_observer(&lc, 5, "observer-1", invalid, None)
            .await
            .unwrap();
        add_observer(&lc, 5, "observer-2", invalid, None)
            .await
            .unwrap();
        let members = lc.quorum().await.members();
        assert_eq!(members, ["f1", "f2", "observer-1:1", "observer-2:1"]);

        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_add_observer_follower_of_a_split_child() {
    simulate(async |env| {
        let lc = env.leader(5).await;
        write(&lc, "a").await.unwrap();
        let range = |min, max| {
            Some(oxia_proto::io::oxia::proto::v1::Int32HashRange {
                min_hash_inclusive: min,
                max_hash_inclusive: max,
                ..Default::default()
            })
        };
        let new_follower = NewFollower {
            term: 5,
            head: follower_head("child-1", (INVALID_TERM, INVALID_OFFSET), None),
            observer: Some(Observer {
                target_shard: Some(10),
                split_hash_range: range(0, 100),
                split_parent_hash_range: range(0, 200),
            }),
            ..NewFollower::default()
        };
        lc.add_follower(&CancellationToken::new(), new_follower)
            .await
            .unwrap();
        assert_eq!(lc.quorum().await.members(), ["child-1:10"]);

        env.eventually(async || !env.replication_provider.snapshots.borrow().is_empty())
            .await;
        let call = env.replication_provider.snapshots.borrow()[0].clone();
        assert_eq!((call.follower.as_str(), call.shard), ("child-1", 10));
        assert_eq!(
            call.metadata,
            vec![
                (METADATA_SPLIT_HASH_RANGE_MIN, "0".to_owned()),
                (METADATA_SPLIT_HASH_RANGE_MAX, "100".to_owned()),
                (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, "0".to_owned()),
                (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "200".to_owned()),
            ]
        );

        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_observer_closed_on_new_term() {
    simulate(async |env| {
        let lc = env.leader(5).await;
        let invalid = (INVALID_TERM, INVALID_OFFSET);
        add_observer(&lc, 5, "observer-1", invalid, None)
            .await
            .unwrap();

        new_term(&lc, 6).await.unwrap();
        assert_eq!(lc.term().await, 6);
        assert_eq!(lc.settled_role().await, Role::Fenced);

        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_remove_observer() {
    simulate(async |env| {
        let lc = env.leader(5).await;
        let target_shard = 10;
        let invalid = (INVALID_TERM, INVALID_OFFSET);
        add_observer(&lc, 5, "observer-1", invalid, Some(target_shard))
            .await
            .unwrap();
        assert_eq!(lc.quorum().await.members(), ["observer-1:10"]);

        remove_observer(&lc, 5, "observer-1", target_shard)
            .await
            .unwrap();
        assert!(lc.quorum().await.members().is_empty());
        // Idempotent
        remove_observer(&lc, 5, "observer-1", target_shard)
            .await
            .unwrap();

        let err = remove_observer(&lc, 4, "observer-1", target_shard)
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");

        lc.close().await;
    })
    .await;
}

/// The leader has the entries 0 and 1 of term 1, and 2 of term 2. The follower has others at 0 and 1, from
/// before, and led term 2 itself. The leader asks it again, or the member of a split child, which observes it for
/// another shard, as it doesn't have the entry that is left at first.
#[compio::test]
async fn test_leader_controller_add_follower_truncates_until_it_has_the_last_entry_of_the_follower()
{
    for (target_shard, first_append) in [(None, 0), (Some(10), INVALID_OFFSET)] {
        simulate(async |env| {
            let lc = env.leader_with_term_history().await;
            let mut left = vec![(INVALID_TERM, INVALID_OFFSET), (0, 1)];
            *env.replication_provider.truncate.borrow_mut() = Box::new(move |_, _| {
                let (term, offset) = left.pop().expect("a third truncation");
                Ok(truncated_to(term, offset))
            });
            if target_shard.is_some() {
                add_observer(&lc, 3, "f1", (2, 5), target_shard).await
            } else {
                add_follower(&lc, 3, "f1", (2, 5), None).await
            }
            .unwrap();
            let truncates = env.replication_provider.truncates.borrow().clone();
            let asked = truncates.iter().map(|(follower, request)| {
                let head = &request.head_entry_id;
                assert_eq!((follower.as_str(), request.term), ("f1", 3));
                assert_eq!(request.shard, target_shard.unwrap_or(SHARD));
                (head.term, head.offset)
            });
            let asked: Vec<_> = asked.collect();
            assert_eq!(asked, [(2, 2), (INVALID_TERM, INVALID_OFFSET)]);
            env.check_first_append("f1", first_append).await;
            lc.close().await;
        })
        .await;
    }
}

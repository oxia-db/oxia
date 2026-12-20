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

use buffa::Message;
use oxia_common::constant::{
    METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN,
};
use oxia_proto::replication::AddFollowerRequest;

use super::fixtures::{SHARD, simulate};
use super::requests::{
    add_follower, add_observer, become_leader_request, become_leader_with, new_term,
    remove_observer, write,
};
use crate::controller::lead::leader_controller::error::LeaderError;
use crate::db::INVALID_TERM;
use crate::wal::INVALID_OFFSET;
use buffa::MessageView;
use oxia_proto::replication::{AddFollowerRequestView, EntryId, ServingStatus};

#[test]
fn test_leader_controller_add_observer_follower() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 5).await.unwrap();
        let request = become_leader_request(5, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]);
        become_leader_with(&lc, &request).await.unwrap();
        let invalid = (INVALID_TERM, INVALID_OFFSET);

        add_follower(&lc, 5, "f2", invalid, None).await.unwrap();
        // The replication factor has no room for another regular follower
        let err = add_follower(&lc, 5, "f3", invalid, None).await.unwrap_err();
        assert!(matches!(err, LeaderError::AllFollowersAttached), "{err}");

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
        assert_eq!(lc.state.borrow().observers.len(), 2);

        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_observer_follower_of_a_split_child() {
    simulate(async |env| {
        let lc = env.leader(5).await;
        write(&lc, "a").await.unwrap();
        let range = |min, max| {
            oxia_proto::io::oxia::proto::v1::Int32HashRange {
                min_hash_inclusive: min,
                max_hash_inclusive: max,
                ..Default::default()
            }
            .into()
        };
        let request = AddFollowerRequest {
            shard: SHARD,
            term: 5,
            follower_name: b"child-1".to_vec(),
            follower_head_entry_id: EntryId {
                term: INVALID_TERM,
                offset: INVALID_OFFSET,
                ..EntryId::default()
            }
            .into(),
            observer: true,
            target_shard: Some(10),
            split_hash_range: range(0, 100),
            split_parent_hash_range: range(0, 200),
            ..AddFollowerRequest::default()
        };
        let bytes = request.encode_to_vec();
        lc.add_follower(&AddFollowerRequestView::decode_view(&bytes).unwrap())
            .await
            .unwrap();
        assert!(lc.state.borrow().observers.contains_key("child-1:10"));

        env.eventually(|| !env.rpc.snapshots.borrow().is_empty())
            .await;
        let call = env.rpc.snapshots.borrow()[0].clone();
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

        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_observer_closed_on_new_term() {
    simulate(async |env| {
        let lc = env.leader(5).await;
        let invalid = (INVALID_TERM, INVALID_OFFSET);
        add_observer(&lc, 5, "observer-1", invalid, None)
            .await
            .unwrap();

        new_term(&lc, 6).await.unwrap();
        assert_eq!(lc.term(), 6);
        assert_eq!(lc.status(), ServingStatus::FENCED);
        assert!(lc.state.borrow().observers.is_empty());

        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_remove_observer() {
    simulate(async |env| {
        let lc = env.leader(5).await;
        let target_shard = 10;
        let invalid = (INVALID_TERM, INVALID_OFFSET);
        add_observer(&lc, 5, "observer-1", invalid, Some(target_shard))
            .await
            .unwrap();
        assert!(lc.state.borrow().observers.contains_key("observer-1:10"));

        remove_observer(&lc, 5, "observer-1", target_shard)
            .await
            .unwrap();
        assert!(lc.state.borrow().observers.is_empty());
        // Idempotent
        remove_observer(&lc, 5, "observer-1", target_shard)
            .await
            .unwrap();

        let err = remove_observer(&lc, 4, "observer-1", target_shard)
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");

        lc.close().await.unwrap();
    });
}

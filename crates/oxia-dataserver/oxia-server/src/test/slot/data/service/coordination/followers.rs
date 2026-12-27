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

use std::rc::Rc;

use oxia_error::{Code, ProtocolError};
use oxia_proto::replication::{
    AddFollowerRequest, BecomeLeaderRequest, EntryId, FreezeShardRequest, RemoveObserverRequest,
};
use oxia_shard::replication::tests::FakeReplicationProvider;
use oxia_shard::{FollowerHead, NewFollower, Observer, Shard, ShardControl};

use super::fixtures::{
    ADD_FOLLOWER, BECOME_LEADER, FREEZE_SHARD, NAMESPACE, NEW_TERM, REMOVE_OBSERVER, become_leader,
    new_term, simulate, simulate_with,
};

#[compio::test]
async fn test_internal_remove_observer() {
    simulate(async |env| {
        let leader = env.leader(1, 1).await;
        let add = NewFollower {
            term: 1,
            head: FollowerHead {
                name: "observer:6649".to_owned(),
                head_entry_id: EntryId {
                    term: -1,
                    offset: -1,
                    ..EntryId::default()
                },
                commit_offset: None,
            },
            observer: Some(Observer {
                target_shard: Some(2),
                ..Observer::default()
            }),
            ..NewFollower::default()
        };
        leader.add_follower(add).await.unwrap();

        let request = RemoveObserverRequest {
            shard: 1,
            term: 1,
            follower_name: b"observer:6649".to_vec(),
            target_shard: 2,
            ..RemoveObserverRequest::default()
        };
        let (response, status) = env.call(REMOVE_OBSERVER, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());

        let request = RemoveObserverRequest {
            shard: 1,
            term: 2,
            ..RemoveObserverRequest::default()
        };
        let (_, status) = env.call(REMOVE_OBSERVER, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );

        env.shard(3);
        let request = RemoveObserverRequest {
            shard: 3,
            ..request
        };
        let (_, status) = env.call(REMOVE_OBSERVER, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        leader.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_internal_add_follower() {
    simulate(async |env| {
        let follower = env.shard(2);
        follower.open(NAMESPACE, None).await.unwrap();
        let request = AddFollowerRequest {
            shard: 2,
            term: 1,
            follower_name: b"follower:6649".to_vec(),
            ..AddFollowerRequest::default()
        };
        let (_, status) = env.call(ADD_FOLLOWER, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );

        let leader = env.leader(1, 1).await;
        let request = AddFollowerRequest {
            shard: 1,
            term: 2,
            ..request
        };
        let (_, status) = env.call(ADD_FOLLOWER, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        follower.close().await.unwrap();
        leader.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_internal_add_follower_to_the_leader() {
    let fake = Rc::new(FakeReplicationProvider::default());
    let replication_provider = {
        let fake = Rc::clone(&fake);
        move || fake
    };
    simulate_with(replication_provider, async |env| {
        let shard = env.shard(1);
        env.call(NEW_TERM, &new_term(1, 1)).await;
        let request = BecomeLeaderRequest {
            replication_factor: 2,
            ..become_leader(1, 1)
        };
        let (_, status) = env.call(BECOME_LEADER, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let request = AddFollowerRequest {
            shard: 1,
            term: 1,
            follower_name: b"follower:6649".to_vec(),
            follower_head_entry_id: EntryId {
                term: -1,
                offset: -1,
                ..EntryId::default()
            }
            .into(),
            ..AddFollowerRequest::default()
        };
        let (response, status) = env.call(ADD_FOLLOWER, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());
        shard.close().await.unwrap();
    })
    .await;
}

/// A shard that doesn't lead tells a call to its leader that its term is over, if it is: the
/// call isn't to be tried again. Not in the Go tests.
#[compio::test]
async fn test_internal_calls_to_the_leader_of_an_earlier_term() {
    simulate(async |env| {
        let shard = env.leader(1, 1).await;
        env.call(NEW_TERM, &new_term(1, 2)).await;
        for (term, expected) in [
            (1, ProtocolError::InvalidTerm),
            (2, ProtocolError::NodeIsNotLeader),
        ] {
            let add_follower = AddFollowerRequest {
                shard: 1,
                term,
                ..AddFollowerRequest::default()
            };
            let remove_observer = RemoveObserverRequest {
                shard: 1,
                term,
                ..RemoveObserverRequest::default()
            };
            let freeze = FreezeShardRequest {
                shard: 1,
                term,
                ..FreezeShardRequest::default()
            };
            for (_, status) in [
                env.call(ADD_FOLLOWER, &add_follower).await,
                env.call(REMOVE_OBSERVER, &remove_observer).await,
                env.call(FREEZE_SHARD, &freeze).await,
            ] {
                assert_eq!(ProtocolError::from_status(&status), Some(expected));
            }
        }
        shard.close().await.unwrap();
    })
    .await;
}

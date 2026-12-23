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

use oxia_error::Code;
use oxia_error::ProtocolError;
use oxia_proto::replication::{
    AddFollowerRequest, BecomeLeaderRequest, EntryId, RemoveObserverRequest,
};

use super::fixtures::{
    ADD_FOLLOWER, BECOME_LEADER, NAMESPACE, NEW_TERM, REMOVE_OBSERVER, become_leader, new_term,
    simulate, simulate_with,
};
use oxia_dsdp::controller::term::{FollowerHead, NewFollower, Observer};
use oxia_dsdp::rpc::rpc_provider::tests::FakeReplicationRpc;

#[test]
fn test_internal_remove_observer() {
    simulate(async |env| {
        let director = env.leader(1, 1).await;
        let leader = director.leader().unwrap();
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
        leader.add_follower(&add).await.unwrap();

        let request = RemoveObserverRequest {
            shard: 1,
            term: 1,
            follower_name: b"observer:6649".to_vec(),
            target_shard: 2,
            ..RemoveObserverRequest::default()
        };
        let (response, status) = env.call(&director, REMOVE_OBSERVER, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());

        let request = RemoveObserverRequest {
            shard: 1,
            term: 2,
            ..RemoveObserverRequest::default()
        };
        let (_, status) = env.call(&director, REMOVE_OBSERVER, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );

        let not_leader = env.shard(3);
        let request = RemoveObserverRequest {
            shard: 3,
            ..request
        };
        let (_, status) = env.call(&not_leader, REMOVE_OBSERVER, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        leader.close().await.unwrap();
    });
}

#[test]
fn test_internal_add_follower() {
    simulate(async |env| {
        let follower = env.shard(2);
        follower
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap();
        let request = AddFollowerRequest {
            shard: 2,
            term: 1,
            follower_name: b"follower:6649".to_vec(),
            ..AddFollowerRequest::default()
        };
        let (_, status) = env.call(&follower, ADD_FOLLOWER, &request).await;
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
        let (_, status) = env.call(&leader, ADD_FOLLOWER, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        follower.follower().unwrap().close().await.unwrap();
        leader.leader().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_add_follower_to_the_leader() {
    let fake = Rc::new(FakeReplicationRpc::default());
    let rpc = {
        let fake = Rc::clone(&fake);
        move |_| fake
    };
    simulate_with(rpc, async |env| {
        let director = env.shard(1);
        env.call(&director, NEW_TERM, &new_term(1, 1)).await;
        let request = BecomeLeaderRequest {
            replication_factor: 2,
            ..become_leader(1, 1)
        };
        let (_, status) = env.call(&director, BECOME_LEADER, &request).await;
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
        let (response, status) = env.call(&director, ADD_FOLLOWER, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());
        director.leader().unwrap().close().await.unwrap();
    });
}

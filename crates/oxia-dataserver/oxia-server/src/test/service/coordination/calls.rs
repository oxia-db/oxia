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

use buffa::Message;
use oxia_db::tests::poll_now;
use oxia_error::{Code, ProtocolError};
use oxia_proto::replication::{
    AddFollowerRequest, DeleteShardRequest, FreezeShardRequest, GetStatusRequest,
    RemoveObserverRequest,
};
use oxia_shard::{Shard, ShardDirector};

use super::fixtures::{
    ADD_FOLLOWER, BECOME_LEADER, DELETE_SHARD, FREEZE_SHARD, GET_STATUS, NEW_TERM, REMOVE_OBSERVER,
    become_leader, capture_logs, new_term, simulate,
};

/// A request that isn't a message of the method ends the call, as grpc-go
/// answers one that it can't decode, whatever the method.
#[test]
fn test_internal_call_with_a_request_that_does_not_decode() {
    simulate(async |env| {
        let shard = env.shard(1);
        let methods = [
            NEW_TERM,
            BECOME_LEADER,
            DELETE_SHARD,
            ADD_FOLLOWER,
            REMOVE_OBSERVER,
            FREEZE_SHARD,
            GET_STATUS,
        ];
        for path in methods {
            let status = env.answer(path, b"\xff").await.expect_err(path);
            assert_eq!(status.code(), Code::Internal, "{path}");
            assert!(
                status
                    .message()
                    .starts_with("error decoding the request message"),
                "{path}: {status}"
            );
        }
        shard.close().await.unwrap();
    });
}

/// A handler goes with its call as the coordinator gives up on it, and the shard changes all the
/// same.
#[test]
fn test_internal_change_goes_on_without_its_call() {
    simulate(async |env| {
        let shard = env.leader(1, 1).await;
        let freeze = FreezeShardRequest {
            shard: 1,
            term: 1,
            frozen: true,
            ..FreezeShardRequest::default()
        };
        for (path, request) in [
            (FREEZE_SHARD, freeze.encode_to_vec()),
            (NEW_TERM, new_term(1, 2).encode_to_vec()),
        ] {
            assert!(poll_now(env.answer(path, &request)).is_pending(), "{path}");
        }
        assert_eq!(shard.term().await, 2);
        shard.close().await.unwrap();
    });
}

/// A call is told that no member of the shard is here, even one that opens the shard, if another
/// call deleted it since, or no leader. Once the server closes, each is to be tried again.
#[test]
fn test_internal_calls_for_a_shard_that_is_not_here() {
    simulate(async |env| {
        let add_follower = AddFollowerRequest {
            shard: 1,
            term: 1,
            ..AddFollowerRequest::default()
        };
        let remove_observer = RemoveObserverRequest {
            shard: 1,
            term: 1,
            ..RemoveObserverRequest::default()
        };
        let freeze = FreezeShardRequest {
            shard: 1,
            term: 1,
            ..FreezeShardRequest::default()
        };
        let delete = DeleteShardRequest {
            shard: 1,
            term: 1,
            ..DeleteShardRequest::default()
        };
        let get_status = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let calls = [
            (NEW_TERM, new_term(1, 1).encode_to_vec()),
            (BECOME_LEADER, become_leader(1, 1).encode_to_vec()),
            (DELETE_SHARD, delete.encode_to_vec()),
            (ADD_FOLLOWER, add_follower.encode_to_vec()),
            (REMOVE_OBSERVER, remove_observer.encode_to_vec()),
            (FREEZE_SHARD, freeze.encode_to_vec()),
            (GET_STATUS, get_status.encode_to_vec()),
        ];
        let missing = [
            ProtocolError::NodeIsNotMember,
            ProtocolError::NodeIsNotMember,
            ProtocolError::NodeIsNotMember,
            ProtocolError::NodeIsNotLeader,
            ProtocolError::NodeIsNotLeader,
            ProtocolError::NodeIsNotLeader,
            ProtocolError::NodeIsNotMember,
        ];
        for ((path, message), expected) in calls.iter().zip(missing) {
            let status = env.answer(path, message).await.expect_err(path);
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(expected),
                "{path}"
            );
        }
        env.director.close().await;
        for (path, message) in calls {
            let status = env.answer(path, &message).await.expect_err(path);
            let expected = Some(ProtocolError::ResourceUnavailable);
            assert_eq!(ProtocolError::from_status(&status), expected, "{path}");
        }
        assert!(env.director.get(1, None).is_err());
    });
}

/// The calls of the coordinator are logged, with their shard and term.
#[test]
fn test_internal_calls_log_their_requests() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let shard = env.shard(1);
            env.call(NEW_TERM, &new_term(1, 1)).await;
            env.call(BECOME_LEADER, &become_leader(1, 1)).await;
            let request = RemoveObserverRequest {
                shard: 1,
                term: 1,
                ..RemoveObserverRequest::default()
            };
            env.call(REMOVE_OBSERVER, &request).await;
            let request = FreezeShardRequest {
                shard: 1,
                term: 1,
                ..FreezeShardRequest::default()
            };
            env.call(FREEZE_SHARD, &request).await;
            shard.close().await.unwrap();
        });
    });
    for message in [
        "Received NewTerm request",
        "Received BecomeLeader request",
        "Received RemoveObserver request",
        "Received FreezeShard request",
    ] {
        assert!(
            logs.iter().any(|line| line.contains(message)),
            "{message}: {logs:?}"
        );
    }
}

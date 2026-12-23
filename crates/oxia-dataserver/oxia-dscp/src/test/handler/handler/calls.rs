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

use bytes::Bytes;
use oxia_error::Code;
use oxia_proto::replication::{FreezeShardRequest, RemoveObserverRequest};

use super::fixtures::{
    ADD_FOLLOWER, BECOME_LEADER, FREEZE_SHARD, GET_STATUS, NEW_TERM, REMOVE_OBSERVER, TRUNCATE,
    become_leader, capture_logs, new_term, simulate,
};

/// A request that isn't a message of the method ends the call, as grpc-go
/// answers one that it can't decode, whatever the method.
#[test]
fn test_internal_call_with_a_request_that_does_not_decode() {
    simulate(async |env| {
        let director = env.shard(1);
        let methods = [
            NEW_TERM,
            BECOME_LEADER,
            TRUNCATE,
            ADD_FOLLOWER,
            REMOVE_OBSERVER,
            FREEZE_SHARD,
            GET_STATUS,
        ];
        for path in methods {
            let answer = env.answer(path, Bytes::from_static(b"\xff")).await;
            let status = answer.expect_err(path);
            assert_eq!(status.code(), Code::Internal, "{path}");
            assert!(
                status
                    .message()
                    .starts_with("error decoding the request message"),
                "{path}: {status}"
            );
        }
        director.close_controller().await;
    });
}

/// The calls of the coordinator are logged, with their shard and term.
#[test]
fn test_internal_calls_log_their_requests() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let director = env.shard(1);
            env.call(&director, NEW_TERM, &new_term(1, 1)).await;
            env.call(&director, BECOME_LEADER, &become_leader(1, 1))
                .await;
            let request = RemoveObserverRequest {
                shard: 1,
                term: 1,
                ..RemoveObserverRequest::default()
            };
            env.call(&director, REMOVE_OBSERVER, &request).await;
            let request = FreezeShardRequest {
                shard: 1,
                term: 1,
                ..FreezeShardRequest::default()
            };
            env.call(&director, FREEZE_SHARD, &request).await;
            director.leader().unwrap().close().await.unwrap();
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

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

use std::pin::pin;

use buffa::Message;
use bytes::Bytes;
use http::HeaderMap;
use oxia_common::rpc::grpc::Code;
use oxia_proto::replication::{FreezeShardRequest, RemoveObserverRequest};

use super::fixtures::{
    ADD_FOLLOWER, BECOME_LEADER, DELETE_SHARD, FREEZE_SHARD, GET_STATUS, HANDSHAKE, NEW_TERM,
    REMOVE_OBSERVER, TRUNCATE, become_leader, capture_logs, new_term, simulate,
};
use crate::db::tests::poll_now;
use crate::internal_rpc_server::serve;
use crate::router::method::{Port, find};
use crate::router::shards::Shard;
use crate::router::stream::{Open, ToCaller};

/// A coordinator that goes away before the shard reads its request ends the
/// call without an answer, whatever the method.
#[test]
fn test_internal_call_cancelled_before_its_request() {
    simulate(async |env| {
        let director = env.leader(1, 1).await;
        let methods = [
            NEW_TERM,
            BECOME_LEADER,
            TRUNCATE,
            DELETE_SHARD,
            ADD_FOLLOWER,
            REMOVE_OBSERVER,
            FREEZE_SHARD,
            GET_STATUS,
        ];
        for path in methods {
            let head = Open {
                method: find(Port::Internal, path).unwrap(),
                shard: 1,
                term: None,
                metadata: HeaderMap::new(),
                deadline: None,
            };
            let (caller, end) = env.streams.open_here(head, None);
            drop(caller);
            serve(&director, end).await;
        }
        director.leader().unwrap().close().await.unwrap();
    });
}

/// A coordinator that goes away once it sent its request gets no answer.
#[test]
fn test_internal_call_cancelled_after_its_request() {
    simulate(async |env| {
        let director = env.shard(1);
        let head = Open {
            method: find(Port::Internal, NEW_TERM).unwrap(),
            shard: 1,
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        let request = Bytes::from(new_term(1, 1).encode_to_vec());
        let (caller, end) = env.streams.open_here(head, Some(request));
        env.fs.pause_at(1);
        let mut served = pin!(serve(&director, end));
        assert!(poll_now(served.as_mut()).is_pending());
        drop(caller);
        served.await;
        assert_eq!(
            director.leader().unwrap().status(),
            oxia_proto::replication::ServingStatus::FENCED
        );
        director.leader().unwrap().close().await.unwrap();
    });
}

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
            DELETE_SHARD,
            ADD_FOLLOWER,
            REMOVE_OBSERVER,
            FREEZE_SHARD,
            GET_STATUS,
        ];
        for path in methods {
            let head = Open {
                method: find(Port::Internal, path).unwrap(),
                shard: 1,
                term: None,
                metadata: HeaderMap::new(),
                deadline: None,
            };
            let (caller, end) = env
                .streams
                .open_here(head, Some(Bytes::from_static(b"\xff")));
            serve(&director, end).await;
            let ToCaller::Close(status) = caller.next().await else {
                panic!("{path}: the call got a response")
            };
            assert_eq!(status.code(), Code::Internal, "{path}");
            assert!(
                status
                    .message()
                    .starts_with("error decoding the request message"),
                "{path}: {status}"
            );
        }
        Shard::close(director).await;
    });
}

/// A method that isn't for a shard, which the router answers itself.
#[test]
fn test_internal_method_not_for_a_shard() {
    simulate(async |env| {
        let director = env.shard(1);
        let (_, status) = env.call(&director, HANDSHAKE, &new_term(1, 1)).await;
        assert_eq!(status.code(), Code::Unimplemented, "{status}");
        Shard::close(director).await;
    });
}

/// The calls of the coordinator are logged, with their shard and term.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: logs captured on the test thread")]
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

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

use std::collections::HashMap;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;

use buffa::Message;
use bytes::Bytes;
use http::HeaderMap;
use oxia_common::constant::{DEFAULT_NAMESPACE, ProtocolError};
use oxia_common::rpc::grpc::Code;
use oxia_proto::google::rpc::ErrorInfo;
use oxia_proto::io::oxia::proto::v1::{
    CreateSessionRequest, NamespaceShardsAssignment, ShardAssignment, ShardAssignments,
};

use super::fixtures::{Calls, SHARD, finish, lead, message};
use crate::controller::shards_director::tests::simulate;
use crate::db::tests::{poll_now, puts};
use crate::public_rpc_server::serve;
use crate::router::inbox::inbox;
use crate::router::method::{Port, find};
use crate::router::shards::Shard;
use crate::router::stream::{CoreId, Open, Streams, ToCaller};

#[test]
fn test_leader_hint_without_client() {
    simulate(async |env| {
        let namespace = NamespaceShardsAssignment {
            assignments: vec![ShardAssignment {
                shard: 2,
                leader: b"leader:6648".to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let assignments = ShardAssignments {
            namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        env.assignments.update(Arc::new(assignments.into()));
        let followed = env.shard(2);
        followed
            .get_or_create_follower(DEFAULT_NAMESPACE, 1, None)
            .await
            .unwrap();

        let (sender, _inbox) = inbox();
        let streams = Streams::new(CoreId(0), vec![sender]);
        let head = Open {
            method: find(Port::Public, "/io.oxia.proto.v1.OxiaClient/Read").unwrap(),
            shard: 2,
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        let (caller, end) = streams.open_here(head, Some(Bytes::from_static(b"\x08\x02")));
        Rc::clone(&followed).open(end);

        let ToCaller::Close(status) = caller.next().await else {
            panic!("the call got a response")
        };
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        let info = ErrorInfo::decode_from_slice(&status.details()[0].value).unwrap();
        let hint: HashMap<_, _> = info.metadata.into_iter().collect();
        let expected = [("shard", "2"), ("leader", "leader:6648")]
            .map(|(key, value)| (key.to_owned(), value.to_owned()));
        assert_eq!(hint, HashMap::from(expected));
        Shard::close(followed).await;
    });
}

/// A client that goes away before the shard reads its request ends the call
/// without an answer, whatever the method.
#[test]
fn test_public_rpc_server_call_cancelled_before_its_request() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let methods = [
            "Write",
            "WriteStream",
            "Read",
            "List",
            "RangeScan",
            "GetNotifications",
            "GetSequenceUpdates",
            "CreateSession",
            "KeepAlive",
            "CloseSession",
        ];
        for method in methods {
            let (caller, end) = calls.open(&led, method, None);
            drop(caller);
            serve(&led, end).await;
        }
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_call_cancelled_after_its_request() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let request = CreateSessionRequest {
            shard: SHARD,
            session_timeout_ms: 5_000,
            ..CreateSessionRequest::default()
        };
        let (caller, end) = calls.open(&led, "CreateSession", Some(message(&request)));
        {
            let mut served = pin!(serve(&led, end));
            assert!(poll_now(served.as_mut()).is_pending());
            drop(caller);
            served.await;
        }
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_call_with_a_request_that_does_not_decode() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let request = Some(Bytes::from_static(b"\xff"));
        let (caller, served) = calls.stream(&led, "Write", request);
        let (_, status) = finish(&caller).await;
        served.await;
        assert_eq!(status.code(), Code::Internal);
        assert!(
            status
                .message()
                .starts_with("error decoding the request message"),
            "{status}"
        );
        Shard::close(led).await;
    });
}

/// A method that isn't for a shard, which the router answers itself.
#[test]
fn test_public_rpc_server_method_not_for_a_shard() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let (caller, served) = calls.stream(&led, "GetShardAssignments", None);
        let (_, status) = finish(&caller).await;
        assert_eq!(status.code(), Code::Unimplemented, "{}", status.message());
        served.await;
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_closed_director() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        Shard::close(Rc::clone(&led)).await;
        let (_, status) = Calls::new().call(&led, "Write", &puts(vec![])).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    });
}

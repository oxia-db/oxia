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
use std::sync::Arc;

use crate::slot::ShardAssignmentsDispatcher;
use buffa::Message;
use bytes::Bytes;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::tests::{put, puts};
use oxia_error::{Code, ProtocolError};
use oxia_proto::google::rpc::{ErrorInfo, Status as RpcStatus};
use oxia_proto::io::oxia::proto::v1::{ListRequest, RangeScanRequest, ReadRequest};
use oxia_shard::error::ShardError;
use oxia_shard::tests::{simulate, simulate_once};
use oxia_shard::{Role, Shard, ShardDirector};

use super::fixtures::{
    Calls, ToCaller, capture_logs, finish, handlers, lead, next_reply, serve, stream_of,
};
use crate::service::client::complain;
use crate::service::tests::fixtures::assignments;

/// The methods that stream their replies to a client that reads.
const STREAMS: [&str; 3] = ["Read", "List", "RangeScan"];

#[test]
fn test_leader_hint_without_client() {
    simulate(async |env| {
        let version = assignments(&[(DEFAULT_NAMESPACE, &[(2, "leader:6648")])]);
        let assignments = ShardAssignmentsDispatcher::new();
        assignments.update(Arc::new(version.into()));
        let followed = env.shard(2);
        followed.open(DEFAULT_NAMESPACE, None).await.unwrap();

        let request = Some(Bytes::from_static(b"\x08\x02"));
        let calls = Calls::with_assignments(&env, assignments);
        let (caller, end) = calls.open(&followed, "Read", request);
        serve(end).await;

        let ToCaller::Close(status) = caller.next().await else {
            panic!("the call got a response")
        };
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        let details = RpcStatus::decode_from_slice(status.details())
            .unwrap()
            .details;
        let info = ErrorInfo::decode_from_slice(&details[0].value).unwrap();
        let hint: HashMap<_, _> = info.metadata.into_iter().collect();
        let expected = [("shard", "2"), ("leader", "leader:6648")]
            .map(|(key, value)| (key.to_owned(), value.to_owned()));
        assert_eq!(hint, HashMap::from(expected));
        followed.close().await.unwrap();
    });
}

#[test]
fn test_public_rpc_server_call_with_a_request_that_does_not_decode() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let methods = ["Write", "Read", "List", "RangeScan"];
        for method in methods {
            let request = Bytes::from_static(b"\xff");
            let (caller, served) = calls.stream(&led, method, Some(request));
            let (_, status) = finish(&caller).await;
            served.await;
            assert_eq!(status.code(), Code::Internal, "{method}");
            assert!(
                status
                    .message()
                    .starts_with("error decoding the request message"),
                "{method}: {status}"
            );
        }
        led.close().await.unwrap();
    });
}

/// A slot without the shard sends the clients to its leader. One that closes has them try
/// again.
#[test]
fn test_public_rpc_server_calls_for_a_shard_that_is_not_here() {
    simulate(async |env| {
        let handlers = handlers(&env, ShardAssignmentsDispatcher::new());
        // The shard is the field 1 of each request
        let request = b"\x08\x01";
        let calls = async || {
            let mut answers = vec![handlers.write(request).await];
            for method in STREAMS {
                let request = Bytes::from_static(request);
                let mut stream = stream_of(&handlers, method, request).await;
                answers.push(next_reply(&mut stream).await.unwrap());
            }
            answers
        };
        for refused in calls().await {
            let status = refused.unwrap_err();
            let error = ProtocolError::from_status(&status);
            assert_eq!(error, Some(ProtocolError::NodeIsNotLeader), "{status}");
        }
        env.director.close().await;
        for refused in calls().await {
            let status = refused.unwrap_err();
            let error = ProtocolError::from_status(&status);
            assert_eq!(error, Some(ProtocolError::ResourceUnavailable), "{status}");
        }
    });
}

/// A call that leaves out the shard that it must name.
#[test]
fn test_public_rpc_server_call_without_its_shard() {
    simulate(async |env| {
        let handlers = handlers(&env, ShardAssignmentsDispatcher::new());
        let mut answers = vec![handlers.write(b"").await];
        for method in ["Read", "List", "RangeScan"] {
            let mut stream = stream_of(&handlers, method, Bytes::new()).await;
            answers.push(next_reply(&mut stream).await.unwrap());
        }
        for refused in answers {
            let status = refused.unwrap_err();
            assert_eq!(status.code(), Code::InvalidArgument);
            assert_eq!(status.message(), "shard id is required");
        }
    });
}

#[test]
fn test_public_rpc_server_closed_director() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        led.close().await.unwrap();
        let (_, status) = Calls::new(&env).call(&led, "Write", &puts(vec![])).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    });
}

/// The server logs the calls that the leader fails, as Go's: a write that the
/// disk refuses as a warning, and the calls of a leader that closed, which its
/// clients retry on another node, at debug level.
#[test]
fn test_public_rpc_server_logs_the_failed_calls() {
    let logs = capture_logs(|| {
        simulate_once(async |env| {
            let led = lead(&env, &[]).await;
            let calls = Calls::new(&env);
            let write = puts(vec![put("a", "v")]);
            led.close_log().await;
            calls.call(&led, "Write", &write).await;

            let _ = led.close().await;
            calls.call(&led, "Write", &write).await;
            calls.call(&led, "Read", &ReadRequest::default()).await;
            calls.call(&led, "List", &ListRequest::default()).await;
            let scan = RangeScanRequest::default();
            calls.call(&led, "RangeScan", &scan).await;
            led.close().await.unwrap();
        });
    });
    let expected = [
        ("WARN", "Failed to perform write operation"),
        ("DEBUG", "Failed to perform write operation"),
        ("DEBUG", "Failed to perform read operation"),
        ("DEBUG", "Failed to perform list operation"),
        ("DEBUG", "Failed to perform range scan operation"),
    ];
    assert_eq!(logs.len(), expected.len(), "{logs:#?}");
    for (log, (level, message)) in logs.iter().zip(expected) {
        assert!(log.contains(level) && log.contains(message), "{logs:#?}");
    }
}

/// The status of a failure tells how it is logged.
#[test]
fn test_log_failure() {
    let logs = capture_logs(|| {
        complain("Failed", ShardError::DatabaseReplaced);
        complain(
            "Redirected",
            ShardError::NotLeader {
                role: Role::Follower,
            },
        );
        complain("Unavailable", ShardError::Closed);
        complain("Cancelled", ShardError::Cancelled);
    });
    assert_eq!(logs.len(), 3, "{logs:?}");
    assert!(logs[0].contains("WARN"), "{logs:?}");
    assert!(logs[0].contains("Failed error="), "{logs:?}");
    assert!(logs[1].contains("DEBUG"), "{logs:?}");
    assert!(logs[1].contains("Redirected"), "{logs:?}");
    assert!(logs[2].contains("DEBUG"), "{logs:?}");
    assert!(logs[2].contains("Unavailable"), "{logs:?}");
}

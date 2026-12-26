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
use std::sync::Arc;
use std::time::Duration;

use crate::slot::ShardAssignmentsDispatcher;
use buffa::Message;
use bytes::Bytes;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::tests::{poll_now, put, puts, session_of};
use oxia_error::{Code, ProtocolError};
use oxia_proto::google::rpc::{ErrorInfo, Status as RpcStatus};
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequest, CreateSessionRequest, ListRequest, RangeScanRequest, ReadRequest,
};
use oxia_shard::error::ShardError;
use oxia_shard::rpc::LocalClient;
use oxia_shard::tests::{simulate, simulate_once};
use oxia_shard::{Role, Shard, ShardDirector};

use super::fixtures::{
    Calls, SHARD, ToCaller, capture_logs, finish, handlers, lead, message, serve, stream_of,
    within, write_on,
};
use crate::service::client::complain;
use crate::service::tests::fixtures::assignments;

/// The methods that stream their replies to a client that reads.
const STREAMS: [&str; 5] = [
    "Read",
    "List",
    "RangeScan",
    "GetNotifications",
    "GetSequenceUpdates",
];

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
        serve(&followed, end).await;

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

/// A call ends once its client is gone. The shard goes on with what it asked for: here the creation
/// of a session, then its close.
#[test]
fn test_public_rpc_server_call_cancelled_after_its_request() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let cancel = async |method: &str, request: Bytes| {
            let (caller, end) = calls.open(&led, method, Some(request));
            let mut served = pin!(serve(&led, end));
            assert!(poll_now(served.as_mut()).is_pending());
            drop(caller);
            assert!(poll_now(served).is_ready());
        };
        let create = CreateSessionRequest {
            shard: SHARD,
            session_timeout_ms: 5 * 60 * 1000,
            ..CreateSessionRequest::default()
        };
        cancel("CreateSession", message(&create)).await;
        // The offset of its entry, the first of the shard
        let session_id = 0;
        let created = async {
            while led.keep_alive(session_id).await.is_err() {
                oxia_rt::sleep(Duration::from_millis(1)).await;
            }
        };
        assert!(within(created).await);
        assert!(led.value_of(&session_of(session_id)).await.is_some());

        let close = CloseSessionRequest {
            shard: SHARD,
            session_id,
            ..CloseSessionRequest::default()
        };
        cancel("CloseSession", message(&close)).await;
        let closed = async {
            while led.value_of(&session_of(session_id)).await.is_some() {
                oxia_rt::sleep(Duration::from_millis(1)).await;
            }
        };
        assert!(within(closed).await);
        let err = led.keep_alive(session_id).await.unwrap_err();
        assert!(matches!(err, ShardError::SessionNotFound), "{err}");
        led.close().await.unwrap();
    });
}

#[test]
fn test_public_rpc_server_call_with_a_request_that_does_not_decode() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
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
            let request = Bytes::from_static(b"\xff");
            let (caller, served) = calls.stream(&led, method, Some(request.clone()));
            if method == "WriteStream" {
                caller.send(request).await;
            }
            let (_, status) = finish(&caller).await;
            served.await.unwrap();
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
            let (_client, requests, replies) = LocalClient::open(1);
            let mut answers = vec![
                handlers.write(request).await,
                handlers.create_session(request).await,
                handlers.keep_alive(request).await,
                handlers.close_session(request).await,
                handlers
                    .write_stream(SHARD, requests, replies)
                    .await
                    .map(|()| Bytes::new()),
            ];
            for method in STREAMS {
                let request = Bytes::from_static(request);
                let stream = stream_of(&handlers, method, request).await;
                answers.push(stream.into_single().await);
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
            let stream = stream_of(&handlers, method, Bytes::new()).await;
            answers.push(stream.into_single().await);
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
            let (caller, served) = calls.stream(&led, "WriteStream", None);
            write_on(&caller, &write).await;
            finish(&caller).await;
            served.await.unwrap();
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

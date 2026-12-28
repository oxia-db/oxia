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

use buffa::Message;
use bytes::Bytes;
use grpc_compio::{Request, Response};
use oxia_ds_db::tests::{poll_now, put, puts, session_of};
use oxia_ds_shard::error::ShardError;
use oxia_ds_shard::tests::simulate;
use oxia_ds_shard::{Role, ShardDirector, ShardSession};
use oxia_error::{Code, ProtocolError};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::google::rpc::{ErrorInfo, Status as RpcStatus};
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequest, CreateSessionRequest, ListRequest, RangeScanRequest, ReadRequest,
    WriteRequest,
};
use oxia_proto::services::v1::oxia_client_server::OxiaClient;

use super::fixtures::{
    Calls, SHARD, ToCaller, capture_logs, finish, lead, message, serve, service, stream_of, view,
    within, write_on,
};
use crate::assignments::SlotAssignments;
use crate::data::handler::client::complain;
use crate::tests::fixtures::assignments;

/// The methods that stream their replies to a client that reads.
const STREAMS: [&str; 5] = [
    "Read",
    "List",
    "RangeScan",
    "GetNotifications",
    "GetSequenceUpdates",
];

#[compio::test]
async fn test_leader_hint_without_client() {
    simulate(async |env| {
        let version = assignments(&[(DEFAULT_NAMESPACE, &[(2, "leader:6648")])]);
        let assignments = SlotAssignments::new();
        assignments.update(Arc::new(version.into()));
        let followed = env.shard(2);
        followed.open(None).await.unwrap();

        let calls = Calls::with_assignments(&env, assignments);
        let request = Bytes::from_static(b"\x08\x02");
        let (reading, end) = calls.open(&followed, "Read", request);
        serve(end).await;
        let (writing, served) = calls.write_stream(&followed).await;
        for caller in [reading, writing] {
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
        }
        drop(served);
        followed.close().await;
    })
    .await;
}

/// A call ends once its client is gone. The shard goes on with what it asked for: here the creation
/// of a session, then its close.
#[compio::test]
async fn test_public_rpc_server_call_cancelled_after_its_request() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let cancel = async |method: &str, request: Bytes| {
            let (caller, end) = calls.open(&led, method, request);
            let mut served = pin!(serve(end));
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
        led.close().await;
    })
    .await;
}

/// A slot without the shard sends the clients to its leader. One that closes has them try
/// again.
#[compio::test]
async fn test_public_rpc_server_calls_for_a_shard_that_is_not_here() {
    simulate(async |env| {
        let calls = Calls::new(&env);
        let service = service(&env.director, SlotAssignments::new());
        // The shard is the field 1 of each request
        let request = Bytes::from_static(b"\x08\x01");
        let write = WriteRequest {
            shard: Some(SHARD),
            ..WriteRequest::default()
        };
        let shard = SHARD.to_string();
        let headers = [("shard-id", &*shard), ("namespace", DEFAULT_NAMESPACE)];
        let call_each = async || {
            let answered = [
                service.write(Request::new(write.clone())).await,
                service
                    .create_session(Request::new(view(request.clone())))
                    .await,
                service
                    .keep_alive(Request::new(view(request.clone())))
                    .await,
                service
                    .close_session(Request::new(view(request.clone())))
                    .await,
            ];
            let mut answers = Vec::from(answered.map(|answer| answer.map(Response::into_inner)));
            let (writing, _) = calls.write_stream_with(headers).await;
            let (_, refused) = finish(&writing).await;
            answers.push(Err(refused));
            for method in STREAMS {
                let stream = stream_of(&service, method, request.clone()).await;
                answers.push(stream.into_single().await);
            }
            answers
        };
        for refused in call_each().await {
            let status = refused.unwrap_err();
            let error = ProtocolError::from_status(&status);
            assert_eq!(error, Some(ProtocolError::NodeIsNotLeader), "{status}");
        }
        env.director.close().await;
        for refused in call_each().await {
            let status = refused.unwrap_err();
            let error = ProtocolError::from_status(&status);
            assert_eq!(error, Some(ProtocolError::ResourceUnavailable), "{status}");
        }
    })
    .await;
}

/// A call that leaves out the shard that it must name.
#[compio::test]
async fn test_public_rpc_server_call_without_its_shard() {
    simulate(async |env| {
        let service = service(&env.director, SlotAssignments::new());
        let write = service.write(Request::new(WriteRequest::default())).await;
        let mut answers = vec![write.map(Response::into_inner)];
        for method in ["Read", "List", "RangeScan"] {
            let stream = stream_of(&service, method, Bytes::new()).await;
            answers.push(stream.into_single().await);
        }
        for refused in answers {
            let status = refused.unwrap_err();
            assert_eq!(status.code(), Code::InvalidArgument);
            assert_eq!(status.message(), "shard id is required");
        }
    })
    .await;
}

#[compio::test]
async fn test_public_rpc_server_closed_director() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        led.close().await;
        let (_, status) = Calls::new(&env).call(&led, "Write", &puts(vec![])).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    })
    .await;
}

/// The server logs the calls that the leader fails, as Go's: a write that the
/// disk refuses as a warning, and the calls of a leader that closed, which its
/// clients retry on another node, at debug level.
#[compio::test]
async fn test_public_rpc_server_logs_the_failed_calls() {
    let logs = capture_logs(async {
        simulate(async |env| {
            let led = lead(&env, &[]).await;
            let calls = Calls::new(&env);
            let write = puts(vec![put("a", "v")]);
            led.close_log().await;
            calls.call(&led, "Write", &write).await;

            led.close().await;
            calls.call(&led, "Write", &write).await;
            let (caller, served) = calls.write_stream(&led).await;
            write_on(&caller, &write).await;
            finish(&caller).await;
            served.await.unwrap();
            calls.call(&led, "Read", &ReadRequest::default()).await;
            calls.call(&led, "List", &ListRequest::default()).await;
            let scan = RangeScanRequest::default();
            calls.call(&led, "RangeScan", &scan).await;
            led.close().await;
        })
        .await;
    })
    .await;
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
#[compio::test]
async fn test_log_failure() {
    let logs = capture_logs(async {
        complain("Failed", ShardError::StreamEnded);
        complain(
            "Redirected",
            ShardError::NotLeader {
                role: Role::Follower,
            },
        );
        complain("Unavailable", ShardError::Closed);
        complain("Cancelled", ShardError::Cancelled);
    })
    .await;
    assert_eq!(logs.len(), 3, "{logs:?}");
    assert!(logs[0].contains("WARN"), "{logs:?}");
    assert!(logs[0].contains("Failed error="), "{logs:?}");
    assert!(logs[1].contains("DEBUG"), "{logs:?}");
    assert!(logs[1].contains("Redirected"), "{logs:?}");
    assert!(logs[2].contains("DEBUG"), "{logs:?}");
    assert!(logs[2].contains("Unavailable"), "{logs:?}");
}

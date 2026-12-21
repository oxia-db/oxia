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

use crate::controller::lead::session_manager::MAX_SESSION_TIMEOUT;
use buffa::Message;
use oxia_error::Code;
use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequest, CreateSessionRequest, CreateSessionResponse, SessionHeartbeat,
};

use super::fixtures::{Calls, SHARD, capture_logs, lead};
use crate::controller::shards_director::tests::simulate;
use crate::router::shards::Shard;

#[test]
#[cfg_attr(compio_sim, ignore = "sim: logs captured on the test thread")]
fn test_public_rpc_server_sessions_not_leader() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let led = lead(&env, &[]).await;
            led.leader().unwrap().close().await.unwrap();
            let calls = Calls::new();
            let create = CreateSessionRequest {
                shard: SHARD,
                ..CreateSessionRequest::default()
            };
            let (_, status) = calls.call(&led, "CreateSession", &create).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::NodeIsNotLeader)
            );
            let heartbeat = SessionHeartbeat {
                shard: SHARD,
                session_id: 5,
                ..SessionHeartbeat::default()
            };
            let (_, status) = calls.call(&led, "KeepAlive", &heartbeat).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::NodeIsNotLeader)
            );
            let close = CloseSessionRequest {
                shard: SHARD,
                ..CloseSessionRequest::default()
            };
            let (_, status) = calls.call(&led, "CloseSession", &close).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::NodeIsNotLeader)
            );
            Shard::close(led).await;
        })
    });
    assert!(
        logs.iter().any(|line| line.contains("Session keep alive")),
        "{logs:?}"
    );
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: logs captured on the test thread")]
fn test_public_rpc_server_sessions() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let led = lead(&env, &[]).await;
            let calls = Calls::new();
            let request = CreateSessionRequest {
                shard: SHARD,
                // The longest timeout: the session must not expire on the real
                // clock of a loaded machine between the calls
                session_timeout_ms: u32::try_from(MAX_SESSION_TIMEOUT.as_millis()).unwrap(),
                ..CreateSessionRequest::default()
            };
            let (responses, status) = calls.call(&led, "CreateSession", &request).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            let session = CreateSessionResponse::decode_from_slice(&responses[0])
                .unwrap()
                .session_id;

            let heartbeat = SessionHeartbeat {
                shard: SHARD,
                session_id: session,
                ..SessionHeartbeat::default()
            };
            let (responses, status) = calls.call(&led, "KeepAlive", &heartbeat).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            assert_eq!(responses.len(), 1);

            let close = CloseSessionRequest {
                shard: SHARD,
                session_id: session,
                ..CloseSessionRequest::default()
            };
            let (responses, status) = calls.call(&led, "CloseSession", &close).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            assert_eq!(responses.len(), 1);

            // The session is gone
            let (_, status) = calls.call(&led, "KeepAlive", &heartbeat).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::SessionNotFound)
            );
            Shard::close(led).await;
        })
    });
    // The heartbeats are logged at debug level
    assert!(
        logs.iter().any(|line| line.contains("Session keep alive")),
        "{logs:?}"
    );
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: logs captured on the test thread")]
fn test_public_rpc_server_close_session_error() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let led = lead(&env, &[]).await;
            let calls = Calls::new();
            let close = CloseSessionRequest {
                shard: SHARD,
                session_id: 5,
                ..CloseSessionRequest::default()
            };
            let (_, status) = calls.call(&led, "CloseSession", &close).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::SessionNotFound)
            );

            led.leader().unwrap().close().await.unwrap();
            let (_, status) = calls.call(&led, "CloseSession", &close).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::NodeIsNotLeader)
            );
            let request = CreateSessionRequest {
                shard: SHARD,
                session_timeout_ms: 5_000,
                ..CreateSessionRequest::default()
            };
            let (_, status) = calls.call(&led, "CreateSession", &request).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::NodeIsNotLeader)
            );
            Shard::close(led).await;
        })
    });
    // A session that is already gone is not worth a warning
    let warnings = logs
        .iter()
        .filter(|line| line.contains("Failed to close session"));
    assert_eq!(warnings.count(), 1, "{logs:?}");
}

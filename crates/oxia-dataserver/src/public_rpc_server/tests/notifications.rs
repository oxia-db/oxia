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
use std::time::Duration;

use buffa::Message;
use oxia_common::constant::ProtocolError;
use oxia_common::rpc::grpc::Code;
use oxia_proto::io::oxia::proto::v1::{
    GetSequenceUpdatesRequest, GetSequenceUpdatesResponse, NotificationBatch, NotificationsRequest,
    PutRequest,
};

use super::fixtures::{Calls, SHARD, capture_logs, finish, lead, message};
use crate::controller::shards_director::tests::simulate;
use crate::db::tests::{poll_now, put, puts};
use crate::public_rpc_server::serve;
use crate::router::shards::Shard;
use crate::router::stream::ToCaller;

#[test]
fn test_public_rpc_server_get_notifications() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let request = NotificationsRequest {
            shard: SHARD,
            start_offset_exclusive: Some(-1),
            ..NotificationsRequest::default()
        };
        let (caller, served) = calls.stream(&led, "GetNotifications", Some(message(&request)));
        calls.call(&led, "Write", &puts(vec![put("a", "v")])).await;
        // The batches of the entries without notifications come first
        let batch = loop {
            let ToCaller::Message(message) = caller.next().await else {
                panic!("no notifications")
            };
            let batch = NotificationBatch::decode_from_slice(&message).unwrap();
            if !batch.notifications.is_empty() {
                break batch;
            }
        };
        assert_eq!(batch.notifications[0].key.as_deref(), Some(&b"a"[..]));

        // The client goes away
        drop(caller);
        served.await;
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_get_notifications_leader_closed() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let request = NotificationsRequest {
            shard: SHARD,
            start_offset_exclusive: Some(-1),
            ..NotificationsRequest::default()
        };
        let (caller, served) = calls.stream(&led, "GetNotifications", Some(message(&request)));
        led.runtime().sleep(Duration::from_secs(1)).await;
        led.leader().unwrap().close().await.unwrap();
        let (_, status) = finish(&caller).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
        served.await;
        Shard::close(led).await;
    });
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: logs captured on the test thread")]
fn test_public_rpc_server_get_sequence_updates() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let led = lead(&env, &[]).await;
            let calls = Calls::new();
            let sequential = PutRequest {
                sequence_key_delta: vec![1],
                partition_key: Some("x".into()),
                ..put("a", "v")
            };
            calls.call(&led, "Write", &puts(vec![sequential])).await;

            let request = GetSequenceUpdatesRequest {
                shard: SHARD,
                key: b"a".to_vec(),
                ..GetSequenceUpdatesRequest::default()
            };
            let (caller, served) =
                calls.stream(&led, "GetSequenceUpdates", Some(message(&request)));
            let ToCaller::Message(message) = caller.next().await else {
                panic!("no sequence update")
            };
            let response = GetSequenceUpdatesResponse::decode_from_slice(&message).unwrap();
            assert_eq!(
                response.highest_sequence_key,
                format!("a-{:020}", 1).into_bytes()
            );

            // The waiter ends with the leader
            led.leader().unwrap().close().await.unwrap();
            let (_, status) = finish(&caller).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            served.await;
            Shard::close(led).await;
        })
    });
    assert!(
        logs.iter()
            .any(|line| line.contains("Get sequence update request")),
        "{logs:?}"
    );
}

#[test]
fn test_public_rpc_server_get_sequence_updates_stream_done() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let request = GetSequenceUpdatesRequest {
            shard: SHARD,
            key: b"a".to_vec(),
            ..GetSequenceUpdatesRequest::default()
        };
        let (caller, served) = calls.stream(&led, "GetSequenceUpdates", Some(message(&request)));
        led.runtime().sleep(Duration::from_secs(1)).await;
        drop(caller);
        served.await;
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_get_sequence_updates_error() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        led.leader().unwrap().close().await.unwrap();
        let calls = Calls::new();
        let request = GetSequenceUpdatesRequest {
            shard: SHARD,
            key: b"a".to_vec(),
            ..GetSequenceUpdatesRequest::default()
        };
        let (responses, status) = calls.call(&led, "GetSequenceUpdates", &request).await;
        assert!(responses.is_empty());
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        Shard::close(led).await;
    });
}

/// A client that goes away while the shard waits for the next update ends the
/// call once the update comes.
#[test]
fn test_public_rpc_server_get_sequence_updates_client_gone() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let request = GetSequenceUpdatesRequest {
            shard: SHARD,
            key: b"a".to_vec(),
            ..GetSequenceUpdatesRequest::default()
        };
        let (caller, end) = calls.open(&led, "GetSequenceUpdates", Some(message(&request)));
        {
            let mut served = pin!(serve(&led, end));
            assert!(poll_now(served.as_mut()).is_pending());

            let sequential = PutRequest {
                sequence_key_delta: vec![1],
                partition_key: Some("x".into()),
                ..put("a", "v")
            };
            calls.call(&led, "Write", &puts(vec![sequential])).await;
            drop(caller);
            served.await;
        }
        Shard::close(led).await;
    });
}

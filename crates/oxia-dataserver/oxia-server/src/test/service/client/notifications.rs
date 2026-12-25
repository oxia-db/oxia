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

use std::future::pending;
use std::pin::pin;
use std::time::Duration;

use buffa::Message;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::tests::{poll_now, put, puts};
use oxia_error::{Code, ProtocolError};
use oxia_proto::io::oxia::proto::v1::{
    GetSequenceUpdatesRequest, GetSequenceUpdatesResponse, NotificationBatch, NotificationsRequest,
    PutRequest,
};
use oxia_shard::stream::LocalClient;
use oxia_shard::term::{Leadership, TermConfig};
use oxia_shard::tests::{simulate, simulate_once};

use super::fixtures::{
    Calls, SHARD, ToCaller, capture_logs, fence, finish, handlers, lead, lead_cold, message, serve,
};
use crate::assignment::ShardAssignmentsDispatcher;

#[test]
fn test_public_rpc_server_get_notifications() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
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
        led.close().await.unwrap();
    });
}

#[test]
fn test_public_rpc_server_get_notifications_leader_closed() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let request = NotificationsRequest {
            shard: SHARD,
            start_offset_exclusive: Some(-1),
            ..NotificationsRequest::default()
        };
        let (caller, served) = calls.stream(&led, "GetNotifications", Some(message(&request)));
        oxia_rt::sleep(Duration::from_secs(1)).await;
        led.close().await.unwrap();
        let (_, status) = finish(&caller).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
        served.await;
        led.close().await.unwrap();
    });
}

/// A term without notifications refuses the subscriptions.
#[test]
fn test_public_rpc_server_get_notifications_not_enabled() {
    simulate(async |env| {
        let led = env.shard(SHARD);
        let config = TermConfig::default();
        let fenced = led.new_term(DEFAULT_NAMESPACE, 1, Some(&config)).await;
        fenced.unwrap();
        let leadership = Leadership {
            term: 1,
            replication_factor: 1,
            ..Leadership::default()
        };
        let leading = led.become_leader(DEFAULT_NAMESPACE, &leadership, pending());
        leading.await.unwrap();

        let request = NotificationsRequest {
            shard: SHARD,
            ..NotificationsRequest::default()
        };
        let calls = Calls::new(&env);
        let (responses, status) = calls.call(&led, "GetNotifications", &request).await;
        assert!(responses.is_empty());
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NotificationsNotEnabled)
        );
        led.close().await.unwrap();
    });
}

#[test]
fn test_public_rpc_server_get_sequence_updates() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let led = lead(&env, &[]).await;
            let calls = Calls::new(&env);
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
            led.close().await.unwrap();
            let (_, status) = finish(&caller).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            served.await;
            led.close().await.unwrap();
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
        let calls = Calls::new(&env);
        let request = GetSequenceUpdatesRequest {
            shard: SHARD,
            key: b"a".to_vec(),
            ..GetSequenceUpdatesRequest::default()
        };
        let (caller, served) = calls.stream(&led, "GetSequenceUpdates", Some(message(&request)));
        oxia_rt::sleep(Duration::from_secs(1)).await;
        drop(caller);
        served.await;
        led.close().await.unwrap();
    });
}

#[test]
fn test_public_rpc_server_get_sequence_updates_error() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        fence(&led).await;
        let calls = Calls::new(&env);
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
        led.close().await.unwrap();
    });
}

/// A subscription to a sequence whose last key the disk fails to give.
#[test]
fn test_public_rpc_server_get_sequence_updates_fails_with_the_disk() {
    simulate_once(async |env| {
        let (env, led) = lead_cold(env).await;
        let request = message(&GetSequenceUpdatesRequest {
            shard: SHARD,
            key: b"k100".to_vec(),
            ..GetSequenceUpdatesRequest::default()
        });
        env.fs.fail_at(1);
        let calls = Calls::new(&env);
        let status = calls.end_of(&led, "GetSequenceUpdates", &request).await;
        env.fs.stop_failing();
        assert_eq!(status.code(), Code::Unknown, "{status}");
        led.close().await.unwrap();
    });
}

/// The updates of a sequence stop at the first that a client that is gone doesn't take.
#[test]
fn test_public_rpc_server_get_sequence_updates_stops_without_its_client() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let sequential = PutRequest {
            sequence_key_delta: vec![1],
            partition_key: Some("x".into()),
            ..put("a", "v")
        };
        led.write(puts(vec![sequential])).await.unwrap();
        let request = message(&GetSequenceUpdatesRequest {
            shard: SHARD,
            key: b"a".to_vec(),
            ..GetSequenceUpdatesRequest::default()
        });
        let (client, _requests, replies) = LocalClient::open(1);
        drop(client);
        let handlers = handlers(&env, ShardAssignmentsDispatcher::new());
        let updated = handlers.get_sequence_updates(&request, &replies).await;
        assert_eq!(updated.unwrap_err().code(), Code::Cancelled);
        led.close().await.unwrap();
    });
}

/// A client that goes away while the shard waits for the next update ends the
/// call once the update comes.
#[test]
fn test_public_rpc_server_get_sequence_updates_client_gone() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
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
        led.close().await.unwrap();
    });
}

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

use buffa::{EnumValue, Message};
use bytes::Bytes;
use oxia_db::tests::{put, puts};
use oxia_error::{Code, ProtocolError, Status};
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequest, CreateSessionRequest, CreateSessionResponse, GetRequest,
    GetSequenceUpdatesRequest, GetSequenceUpdatesResponse, ListRequest, ListResponse,
    NotificationBatch, NotificationsRequest, PutRequest, RangeScanRequest, RangeScanResponse,
    ReadRequest, ReadResponse, SessionHeartbeat, ShardAssignments, ShardAssignmentsRequest,
    Status as PutStatus, WriteRequest, WriteResponse,
};
use oxia_proto::replication::{
    BecomeLeaderRequest, KeySortingType, NewTermOptions, NewTermRequest,
};
use oxia_rpc::client::{Client, ClientStream};
use oxia_server_config::InitialShards;
use oxia_shard::tests::NAMESPACE;

use crate::slot::tests::server::{
    AUTHORITY, BECOME_LEADER, GET_SHARD_ASSIGNMENTS, ID, NEW_TERM, Port, Start, TestServer, WRITE,
    WRITE_STREAM, headers, with_server,
};

const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";
const LIST: &str = "/io.oxia.proto.v1.OxiaClient/List";
const RANGE_SCAN: &str = "/io.oxia.proto.v1.OxiaClient/RangeScan";
const GET_NOTIFICATIONS: &str = "/io.oxia.proto.v1.OxiaClient/GetNotifications";
const GET_SEQUENCE_UPDATES: &str = "/io.oxia.proto.v1.OxiaClient/GetSequenceUpdates";
const CREATE_SESSION: &str = "/io.oxia.proto.v1.OxiaClient/CreateSession";
const KEEP_ALIVE: &str = "/io.oxia.proto.v1.OxiaClient/KeepAlive";
const CLOSE_SESSION: &str = "/io.oxia.proto.v1.OxiaClient/CloseSession";

/// Each handler refuses a message that isn't its own, and a stream of writes
/// without its headers, on the slot that accepts it.
#[compio::test]
async fn test_client_service_serves_each_method() {
    with_server(Start::Serving, async |server| {
        for accepting in [0, 1] {
            let client = server.client(accepting, Port::Public, AUTHORITY);
            for path in [
                GET_SHARD_ASSIGNMENTS,
                WRITE,
                READ,
                LIST,
                RANGE_SCAN,
                GET_NOTIFICATIONS,
                GET_SEQUENCE_UPDATES,
                CREATE_SESSION,
                KEEP_ALIVE,
                CLOSE_SESSION,
            ] {
                let refused = invoke(&client, path, b"\xff".to_vec()).await.unwrap_err();
                assert_eq!(refused.code(), Code::Internal, "{path}: {refused}");
                let undecoded = "error decoding the request message";
                assert!(
                    refused.message().starts_with(undecoded),
                    "{path}: {refused}"
                );
            }
            for (fields, missing) in [(&[][..], "shard-id"), (&[("shard-id", "1")], "namespace")] {
                let stream = open(&client, WRITE_STREAM, fields).await;
                let refused = stream.message().await.unwrap_err();
                assert_eq!(refused.code(), Code::Unknown, "{refused}");
                let message = format!("Request must include '{missing}' metadata field");
                assert_eq!(refused.message(), message);
            }
        }
    })
    .await;
}

/// A write that doesn't decode ends its stream, after the responses that the client got.
#[compio::test]
async fn test_client_service_refuses_a_streamed_write_that_does_not_decode() {
    with_server(Start::Serving, async |server| {
        lead(server, 1).await;
        for accepting in [0, 1] {
            let client = server.client(accepting, Port::Public, AUTHORITY);
            let fields = [("shard-id", "1"), ("namespace", NAMESPACE)];
            let writes = open(&client, WRITE_STREAM, &fields).await;
            let write = write_of(1, vec![put("a", "v")]);
            writes.send_message(write.into()).await.unwrap();
            assert_written(&writes.message().await.unwrap().unwrap());

            let undecoded = Bytes::from_static(b"\xff");
            writes.send_message(undecoded).await.unwrap();
            let refused = writes.message().await.unwrap_err();
            assert_eq!(refused.code(), Code::Internal, "{refused}");
            let message = "error decoding the request message: unexpected end of buffer";
            assert_eq!(refused.message(), message);
        }
    })
    .await;
}

/// The clients reach the leader of a shard through either slot, and hear that a
/// shard has no leader here.
#[compio::test]
async fn test_client_service_serves_the_shards_of_every_slot() {
    with_server(Start::Serving, async |server| {
        for shard in [1, 2] {
            lead(server, shard).await;
        }
        for accepting in [0, 1] {
            let client = server.client(accepting, Port::Public, AUTHORITY);
            for shard in [1, 2] {
                serve_shard(&client, shard, accepting).await;
            }
            // The shard 3, which is the first field of each request
            for path in [
                READ,
                GET_NOTIFICATIONS,
                CREATE_SESSION,
                KEEP_ALIVE,
                CLOSE_SESSION,
            ] {
                let refused = invoke(&client, path, b"\x08\x03".to_vec()).await;
                assert_eq!(
                    ProtocolError::from_status(&refused.unwrap_err()),
                    Some(ProtocolError::NodeIsNotLeader),
                    "{path}"
                );
            }
        }
    })
    .await;
}

/// The calls of a client of `shard`, on keys that no other round has.
async fn serve_shard(client: &Client, shard: i64, round: usize) {
    let key = |name: &str| format!("{round}-{name}");
    let watched = NotificationsRequest {
        shard,
        ..Default::default()
    };
    let notifications = open(client, GET_NOTIFICATIONS, &[]).await;
    let watched = watched.encode_to_bytes();
    notifications.send_last_message(watched).await.unwrap();

    let written = write_of(shard, vec![put(key("a"), "1")]);
    let written = invoke(client, WRITE, written).await.unwrap();
    assert_written(&written);

    // In their order, though none waits for the one before
    let id = shard.to_string();
    let fields = [("shard-id", id.as_str()), ("namespace", NAMESPACE)];
    let writes = open(client, WRITE_STREAM, &fields).await;
    for value in ["2", "3"] {
        let write = write_of(shard, vec![put(key("b"), value)]);
        writes.send_message(write.into()).await.unwrap();
    }
    writes.close_send();
    for _ in 0..2 {
        assert_written(&writes.message().await.unwrap().unwrap());
    }
    assert_eq!(writes.message().await.unwrap(), None);

    let read = ReadRequest {
        shard: Some(shard),
        gets: vec![GetRequest {
            key: key("b").into(),
            include_value: true,
            ..Default::default()
        }],
        ..Default::default()
    };
    let read = invoke(client, READ, read.encode_to_vec()).await.unwrap();
    let read = ReadResponse::decode_from_slice(&read).unwrap();
    assert_eq!(read.gets[0].value.as_deref(), Some(&b"3"[..]));

    let list = ListRequest {
        shard: Some(shard),
        start_inclusive: key("a").into(),
        end_exclusive: key("c").into(),
        ..Default::default()
    };
    let list = invoke(client, LIST, list.encode_to_vec()).await.unwrap();
    let list = ListResponse::decode_from_slice(&list).unwrap();
    assert_eq!(list.keys, [key("a").into_bytes(), key("b").into_bytes()]);

    let scan = RangeScanRequest {
        shard: Some(shard),
        start_inclusive: key("a").into(),
        end_exclusive: key("c").into(),
        ..Default::default()
    };
    let scan = invoke(client, RANGE_SCAN, scan.encode_to_vec()).await;
    let scan = RangeScanResponse::decode_from_slice(&scan.unwrap()).unwrap();
    assert_eq!(scan.records.len(), 2);

    // Until the one of this round
    loop {
        let batch = notifications.message().await.unwrap().unwrap();
        let batch = NotificationBatch::decode_from_slice(&batch).unwrap();
        let mut changed = batch.notifications.iter();
        if changed.any(|entry| entry.key.as_deref() == Some(key("b").as_bytes())) {
            break;
        }
    }

    let sequence = GetSequenceUpdatesRequest {
        shard,
        key: key("s").into(),
        ..Default::default()
    };
    let updates = open(client, GET_SEQUENCE_UPDATES, &[]).await;
    let sequence = sequence.encode_to_bytes();
    updates.send_last_message(sequence).await.unwrap();
    let sequential = PutRequest {
        partition_key: Some(b"p".to_vec()),
        sequence_key_delta: vec![1],
        ..put(key("s"), "v")
    };
    let sequential = write_of(shard, vec![sequential]);
    assert_written(&invoke(client, WRITE, sequential).await.unwrap());
    let update = updates.message().await.unwrap().unwrap();
    let update = GetSequenceUpdatesResponse::decode_from_slice(&update).unwrap();
    let last = String::from_utf8(update.highest_sequence_key).unwrap();
    assert!(last.starts_with(&key("s-")), "{last}");

    let create = CreateSessionRequest {
        shard,
        session_timeout_ms: 60_000,
        ..Default::default()
    };
    let created = invoke(client, CREATE_SESSION, create.encode_to_vec()).await;
    let created = CreateSessionResponse::decode_from_slice(&created.unwrap()).unwrap();
    let heartbeat = SessionHeartbeat {
        shard,
        session_id: created.session_id,
        ..Default::default()
    }
    .encode_to_vec();
    invoke(client, KEEP_ALIVE, heartbeat.clone()).await.unwrap();
    let close = CloseSessionRequest {
        shard,
        session_id: created.session_id,
        ..Default::default()
    };
    invoke(client, CLOSE_SESSION, close.encode_to_vec())
        .await
        .unwrap();
    invoke(client, KEEP_ALIVE, heartbeat).await.unwrap_err();
}

/// The assignments of a server that has initial shards name the authority that the client
/// connected to.
#[compio::test]
async fn test_client_service_gives_the_assignments_for_the_authority() {
    with_server(Start::InitialShards, async |server| {
        let shards = InitialShards {
            count: 1,
            key_sorting: KeySortingType::NATURAL,
            notifications_enabled: true,
        };
        server.lead(shards).await;
        for accepting in [0, 1] {
            let client = server.client(accepting, Port::Public, "b:2");
            let request = ShardAssignmentsRequest::default().encode_to_bytes();
            // The slot may not have them yet, and the call then ends
            let assigned = loop {
                let stream = open(&client, GET_SHARD_ASSIGNMENTS, &[]).await;
                stream.send_last_message(request.clone()).await.unwrap();
                if let Ok(assigned) = stream.message().await {
                    break assigned.unwrap();
                }
            };
            let assigned = ShardAssignments::decode_from_slice(&assigned).unwrap();
            let shard = &assigned.namespaces[NAMESPACE].assignments[0];
            assert_eq!(shard.leader, b"b:2");
        }
    })
    .await;
}

/// Has `shard` lead on `server`, alone, with the notifications.
async fn lead(server: &TestServer, shard: i64) {
    let client = server.client(0, Port::Internal, AUTHORITY);
    let fence = NewTermRequest {
        namespace: NAMESPACE.into(),
        shard,
        term: 1,
        options: NewTermOptions {
            enable_notifications: true,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    };
    let lead = BecomeLeaderRequest {
        namespace: NAMESPACE.into(),
        shard,
        term: 1,
        replication_factor: 1,
        ..Default::default()
    };
    for (path, message) in [
        (NEW_TERM, fence.encode_to_bytes()),
        (BECOME_LEADER, lead.encode_to_bytes()),
    ] {
        let answered = client.invoke(path, message, headers(&[ID]), None);
        answered.await.unwrap();
    }
}

async fn invoke(client: &Client, path: &str, message: Vec<u8>) -> Result<Bytes, Status> {
    let answered = client.invoke(path, message.into(), headers(&[]), None);
    answered.await
}

async fn open(client: &Client, path: &str, fields: &[(&'static str, &str)]) -> ClientStream {
    client.open(path, headers(fields), None).await.unwrap()
}

fn write_of(shard: i64, written: Vec<PutRequest>) -> Vec<u8> {
    let request = WriteRequest {
        shard: Some(shard),
        ..puts(written)
    };
    request.encode_to_vec()
}

fn assert_written(response: &Bytes) {
    let response = WriteResponse::decode_from_slice(response).unwrap();
    assert_eq!(response.puts[0].status, EnumValue::from(PutStatus::OK));
}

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

use std::io;
use std::net::TcpListener;
use std::pin::pin;
use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use oxia_db::tests::{poll_now, put, puts, write_entry};
use oxia_error::{Code, ProtocolError, Status};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_proto::replication::{
    AddFollowerRequest, Append, BecomeLeaderRequest, DeleteShardRequest, EntryId,
    FreezeShardRequest, FreezeShardResponse, GetInfoResponse, GetStatusRequest, GetStatusResponse,
    HandshakeRequest, HandshakeResponse, HandshakeStatus, NewTermRequest, RemoveObserverRequest,
    ServingStatus, TruncateRequest,
};
use oxia_rpc::client::{Client, ClientStream};
use oxia_rt::spawn;
use oxia_shard::tests::NAMESPACE;

use crate::grpc::tests::fixtures::{
    ADD_FOLLOWER, AUTHORITY, BECOME_LEADER, DELETE_SHARD, FREEZE_SHARD, GET_INFO,
    GET_SHARD_ASSIGNMENTS, GET_STATUS, HANDSHAKE, ID, NEW_TERM, PUSH, Port, REMOVE_OBSERVER,
    REPLICATE, SEND_SNAPSHOT, Start, TRUNCATE, TestServer, headers, with_server,
};
use crate::slot::tests::fixtures::leading;

/// Each handler refuses a message that isn't its own, and a stream without its
/// headers, on the slot that accepts it.
#[compio::test]
async fn test_internal_services_serve_each_method() {
    with_server(Start::Serving, async |server| {
        for accepting in [0, 1] {
            let client = internal(server, accepting);
            for path in [
                NEW_TERM,
                BECOME_LEADER,
                ADD_FOLLOWER,
                REMOVE_OBSERVER,
                FREEZE_SHARD,
                GET_STATUS,
                DELETE_SHARD,
                HANDSHAKE,
                GET_INFO,
                TRUNCATE,
            ] {
                let refused = call(&client, path, b"\xff".to_vec()).await.unwrap_err();
                assert_eq!(refused.code(), Code::Internal, "{path}: {refused}");
                let message = refused.message();
                let undecoded = "error decoding the request message";
                assert!(message.starts_with(undecoded), "{path}: {refused}");
            }
            for path in [REPLICATE, SEND_SNAPSHOT] {
                let stream = open(&client, path, &[ID]).await;
                let refused = stream.message().await.unwrap_err();
                assert_eq!(refused.code(), Code::Unknown, "{path}: {refused}");
                let message = "Request must include 'shard-id' metadata field";
                assert_eq!(refused.message(), message, "{path}");
            }
        }
    })
    .await;
}

/// A call of another instance is refused for that, even when its message doesn't
/// decode, which Go refuses it for first.
#[compio::test]
async fn test_internal_services_check_the_instance_before_the_message() {
    with_server(Start::Serving, async |server| {
        let other = ("instance-id", "cluster-b");
        for path in [NEW_TERM, GET_STATUS, TRUNCATE] {
            for (fields, code) in [
                (&[other][..], Code::PermissionDenied),
                (&[], Code::Unauthenticated),
                (&[ID], Code::Internal),
            ] {
                let refused = server.call(0, path, fields, b"\xff").await;
                assert_eq!(refused.unwrap_err(), code, "{path} {fields:?}");
            }
        }
    })
    .await;
}

/// The shard of the message counts: a call that comes to another one, which its
/// headers name, isn't served there, and opens nothing.
#[compio::test]
async fn test_internal_services_refuse_a_shard_that_the_headers_do_not_name() {
    with_server(Start::Serving, async |server| {
        let client = internal(server, 0);
        // Each on a slot of its own
        for shard in [1, 2] {
            call(&client, NEW_TERM, new_term(shard, 1)).await.unwrap();
        }
        for (path, message) in [
            (GET_STATUS, vec![0x08, 2]),
            (GET_STATUS, vec![0x08, 7]),
            (NEW_TERM, new_term(2, 5)),
            (NEW_TERM, new_term(7, 5)),
        ] {
            let fields = headers(&[ID, ("shard-id", "1")]);
            let answered = client.invoke(path, message.into(), fields, None);
            let error = ProtocolError::from_status(&answered.await.unwrap_err());
            assert_eq!(error, Some(ProtocolError::NodeIsNotMember), "{path}");
        }
        for shard in [1, 2] {
            assert_eq!(get_status(&client, shard).await.unwrap().term, 1);
        }
        get_status(&client, 7).await.unwrap_err();
    })
    .await;
}

/// The calls for the whole server, on a slot that accepts them.
#[compio::test]
async fn test_coordination_service_answers_for_the_whole_server() {
    with_server(Start::Serving, async |server| {
        let client = internal(server, 1);
        let handshake = HandshakeRequest {
            instance_id: ID.1.into(),
            ..Default::default()
        };
        let answer = call(&client, HANDSHAKE, handshake.encode_to_vec()).await;
        let answer = HandshakeResponse::decode_from_slice(&answer.unwrap()).unwrap();
        let already = HandshakeStatus::HANDSHAKE_STATUS_ALREADY_BOUND;
        assert_eq!(answer.status, already);

        let info = call(&client, GET_INFO, Vec::new()).await.unwrap();
        let info = GetInfoResponse::decode_from_slice(&info).unwrap();
        assert_eq!(info.features_supported, answer.features_supported);

        let push = open(&client, PUSH, &[ID]).await;
        let assignments = ShardAssignments::default().encode_to_bytes();
        push.send_last_message(assignments).await.unwrap();
        assert_eq!(push.single().await.unwrap(), "");
    })
    .await;
}

/// Each version of the assignments comes to the clients of every slot, whichever one accepts the
/// stream of the coordinator.
#[compio::test]
async fn test_push_shard_assignments_reaches_every_slot() {
    with_server(Start::Serving, async |server| {
        let push = open(&internal(server, 1), PUSH, &[ID]).await;
        let mut updates = Vec::new();
        for leader in ["server1", "server2"] {
            let assignments = leading(leader).encode_to_bytes();
            push.send_message(assignments.clone()).await.unwrap();
            if updates.is_empty() {
                for accepting in [0, 1] {
                    let client = server.client(accepting, Port::Public, AUTHORITY);
                    // The slot may not have them yet, and the call then ends
                    let (stream, first) = loop {
                        let stream = open(&client, GET_SHARD_ASSIGNMENTS, &[]).await;
                        stream.send_last_message(Bytes::new()).await.unwrap();
                        if let Ok(first) = stream.message().await {
                            break (stream, first);
                        }
                    };
                    assert_eq!(first, Some(assignments.clone()));
                    updates.push(stream);
                }
            } else {
                for stream in &updates {
                    assert_eq!(stream.message().await.unwrap(), Some(assignments.clone()));
                }
            }
        }
        push.close_send();
        assert_eq!(push.single().await.unwrap(), "");
    })
    .await;
}

/// The life of two shards, each on a slot of its own, through both ways in.
#[compio::test]
async fn test_internal_services_change_the_shards() {
    with_server(Start::Serving, async |server| {
        let clients = [internal(server, 0), internal(server, 1)];
        for (shard, client) in [(1, &clients[1]), (2, &clients[0])] {
            call(client, NEW_TERM, new_term(shard, 1)).await.unwrap();
            let entry = replicate(client, shard, 1).await;
            drop(entry);
            call(client, NEW_TERM, new_term(shard, 2)).await.unwrap();
            // It follows no leader: it has no snapshot to install
            let snapshot = open_shard(client, SEND_SNAPSHOT, shard, 2).await;
            snapshot.close_send();
            let status = snapshot.single().await.unwrap_err();
            assert_eq!(status.message(), "the handler sent no response");

            call(client, BECOME_LEADER, become_leader(shard, 2, None))
                .await
                .unwrap();
        }
        for client in &clients {
            for shard in [1, 2] {
                let status = get_status(client, shard).await.unwrap();
                assert_eq!(status.term, 2);
                assert_eq!(status.status, ServingStatus::LEADER);

                let (term, refused) = (1, Some(ProtocolError::InvalidTerm));
                let truncate = TruncateRequest {
                    shard,
                    term,
                    ..Default::default()
                };
                let add = AddFollowerRequest {
                    shard,
                    term,
                    ..Default::default()
                };
                let remove = RemoveObserverRequest {
                    shard,
                    term,
                    ..Default::default()
                };
                for (path, message) in [
                    (TRUNCATE, truncate.encode_to_vec()),
                    (ADD_FOLLOWER, add.encode_to_vec()),
                    (REMOVE_OBSERVER, remove.encode_to_vec()),
                ] {
                    let status = call(client, path, message).await.unwrap_err();
                    assert_eq!(ProtocolError::from_status(&status), refused, "{path}");
                }
                let freeze = FreezeShardRequest {
                    shard,
                    term: 2,
                    frozen: true,
                    ..Default::default()
                };
                let frozen = call(client, FREEZE_SHARD, freeze.encode_to_vec()).await;
                let frozen = FreezeShardResponse::decode_from_slice(&frozen.unwrap()).unwrap();
                assert_eq!(frozen.head_offset, status.head_offset);
            }
        }
        for shard in [1, 2] {
            call(&clients[0], DELETE_SHARD, delete_shard(shard, 2))
                .await
                .unwrap();
            for client in &clients {
                let status = get_status(client, shard).await.unwrap_err();
                let refused = ProtocolError::from_status(&status);
                assert_eq!(refused, Some(ProtocolError::NodeIsNotMember));
            }
        }
    })
    .await;
}

/// A coordinator that goes away ends the wait of its leader for the followers:
/// the shard then leads for the next one.
#[compio::test]
async fn test_become_leader_ends_as_the_coordinator_goes_away() {
    with_server(Start::Serving, async |server| {
        let client = internal(server, 0);
        call(&client, NEW_TERM, new_term(1, 1)).await.unwrap();
        drop(replicate(&client, 1, 1).await);
        call(&client, NEW_TERM, new_term(1, 2)).await.unwrap();

        // A follower that takes the connection and says nothing
        let follower = TcpListener::bind("127.0.0.1:0").unwrap();
        follower.set_nonblocking(true).unwrap();
        let address = follower.local_addr().unwrap().to_string();
        let leading = spawn({
            let client = client.clone();
            let request = become_leader(1, 2, Some(address));
            async move { call(&client, BECOME_LEADER, request).await }
        });
        let _dialed = loop {
            match follower.accept() {
                Ok(dialed) => break dialed,
                Err(error) => assert_eq!(error.kind(), io::ErrorKind::WouldBlock),
            }
            oxia_rt::sleep(Duration::from_millis(1)).await;
        };
        drop(leading);

        let next = call(&client, BECOME_LEADER, become_leader(1, 2, None));
        let next = oxia_rt::timeout(Duration::from_secs(30), next).await;
        next.expect("the first leader still waits").unwrap();
    })
    .await;
}

/// A shard that is deleted leaves its slot even when the coordinator goes away
/// after the delete, before the ctl slot has heard of it: otherwise it would
/// stay there, closed, until the server starts again.
#[compio::test]
async fn test_delete_shard_leaves_the_slot_when_the_coordinator_goes_away_in_between() {
    with_server(Start::Serving, async |server| {
        let client = internal(server, 0);
        call(&client, NEW_TERM, new_term(1, 5)).await.unwrap();

        let held = server.hold_ctl_slot().await;
        let mut deleting = spawn({
            let client = client.clone();
            async move { call(&client, DELETE_SHARD, delete_shard(1, 5)).await }
        });
        let closed = |status: Result<GetStatusResponse, Status>| {
            let error = status.err().and_then(|s| ProtocolError::from_status(&s));
            error == Some(ProtocolError::ResourceUnavailable)
        };
        while !closed(get_status(&client, 1).await) {
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        // The shard is deleted, and its slot can't tell the ctl slot
        assert!(poll_now(pin!(&mut deleting)).is_pending());
        drop(deleting);
        // On the same connection: the slot has seen that the client is gone
        for _ in 0..10 {
            assert!(closed(get_status(&client, 1).await));
        }
        drop(held);

        for _ in 0..1000 {
            match call(&client, NEW_TERM, new_term(1, 1)).await {
                Ok(_) => break,
                Err(status) => {
                    // The shard is deleted, or has left since the call found its slot
                    let error = ProtocolError::from_status(&status);
                    let left = error == Some(ProtocolError::NodeIsNotMember);
                    assert!(left || status.code() == Code::Unavailable, "{status}");
                }
            }
            oxia_rt::sleep(Duration::from_millis(5)).await;
        }
        for accepting in [0, 1] {
            let status = get_status(&internal(server, accepting), 1).await;
            assert_eq!(status.unwrap().term, 1);
        }
    })
    .await;
}

/// A client of the internal port, on the data slot `accepting`.
fn internal(server: &TestServer, accepting: usize) -> Client {
    server.client(accepting, Port::Internal, AUTHORITY)
}

async fn call(client: &Client, path: &str, message: Vec<u8>) -> Result<Bytes, Status> {
    let answered = client.invoke(path, message.into(), headers(&[ID]), None);
    answered.await
}

async fn open(client: &Client, path: &str, fields: &[(&'static str, &str)]) -> ClientStream {
    let opened = client.open(path, headers(fields), None);
    opened.await.unwrap()
}

/// Opens a stream of the leader of `term` to its follower of `shard`.
async fn open_shard(client: &Client, path: &str, shard: i64, term: i64) -> ClientStream {
    let (shard, term) = (shard.to_string(), term.to_string());
    let fields = [
        ID,
        ("namespace", NAMESPACE),
        ("shard-id", &shard),
        ("term", &term),
    ];
    open(client, path, &fields).await
}

/// Replicates the first entry of `shard`, and returns the stream.
async fn replicate(client: &Client, shard: i64, term: i64) -> ClientStream {
    let stream = open_shard(client, REPLICATE, shard, term).await;
    let mut entry = write_entry(0, puts(vec![put("k", "v")]));
    entry.term = term;
    let append = Append {
        term,
        entry: entry.into(),
        commit_offset: -1,
        ..Default::default()
    };
    stream.send_message(append.encode_to_bytes()).await.unwrap();
    assert!(stream.message().await.unwrap().is_some());
    stream
}

async fn get_status(client: &Client, shard: i64) -> Result<GetStatusResponse, Status> {
    let request = GetStatusRequest {
        shard,
        ..Default::default()
    };
    let answer = call(client, GET_STATUS, request.encode_to_vec()).await?;
    Ok(GetStatusResponse::decode_from_slice(&answer).unwrap())
}

fn new_term(shard: i64, term: i64) -> Vec<u8> {
    let request = NewTermRequest {
        namespace: NAMESPACE.into(),
        shard,
        term,
        ..Default::default()
    };
    request.encode_to_vec()
}

/// The request to lead `shard`, alone, or with the empty `follower`.
fn become_leader(shard: i64, term: i64, follower: Option<String>) -> Vec<u8> {
    let head = EntryId {
        term: -1,
        offset: -1,
        ..Default::default()
    };
    let request = BecomeLeaderRequest {
        namespace: NAMESPACE.into(),
        shard,
        term,
        replication_factor: if follower.is_some() { 2 } else { 1 },
        follower_maps: follower
            .into_iter()
            .map(|name| (name, head.clone()))
            .collect(),
        ..Default::default()
    };
    request.encode_to_vec()
}

fn delete_shard(shard: i64, term: i64) -> Vec<u8> {
    let request = DeleteShardRequest {
        namespace: NAMESPACE.into(),
        shard,
        term,
        ..Default::default()
    };
    request.encode_to_vec()
}

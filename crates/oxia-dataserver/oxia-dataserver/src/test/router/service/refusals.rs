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
use oxia_error::{Code, ProtocolError, Status};

use oxia_rpc::test_client::{answer, expected, start, start_open};

use super::fixtures::{
    FREEZE_SHARD, GET_INFO, GET_STATUS, ID, NEW_TERM, PUSH, READ, REPLICATE, TestServer,
    WRITE_STREAM, on_one_slot_and_two,
};

#[test]
fn test_internal_get_info_rejected_while_uninitialized() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, None, false).await;
        let client = server.internal();
        let (response, _send) = start(&client, GET_INFO, &[], &[b""]).await;
        let (_, (code, _, _)) = answer(response).await;
        assert_eq!(code, "14");
    });
}

#[test]
fn test_internal_protected_rpc_rejected_while_uninitialized() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, None, false).await;
        let client = server.internal();
        let (response, _send) = start(&client, PUSH, &[], &[]).await;
        let (_, (code, _, _)) = answer(response).await;
        assert_eq!(code, "14");
    });
}

#[test]
fn test_internal_health_check_remains_open_while_uninitialized() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, None, false).await;
        let check = "/grpc.health.v1.Health/Check";
        let (response, _send) = start(&server.internal(), check, &[], &[b""]).await;
        // HealthCheckResponse{Status: SERVING}
        let ok = Status::new(Code::Ok, "");
        assert_eq!(answer(response).await, expected(&[b"\x08\x01"], &ok));
    });
}

#[test]
fn test_internal_replicate_rejects_wrong_instance_id() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, Some("cluster-a"), false).await;
        let client = server.internal();
        // The client doesn't end its request: the router answers first
        let (response, _send) =
            start_open(&client, REPLICATE, &[("instance-id", "cluster-b")]).await;
        let (_, (code, _, _)) = answer(response).await;
        assert_eq!(code, "7");
    });
}

#[test]
fn test_internal_freeze_shard_get_leader_error() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, Some("cluster-a"), false).await;
        let client = server.internal();
        // FreezeShardRequest{Shard: 1, Term: 1}
        let (response, _send) = start(&client, FREEZE_SHARD, &[ID], &[b"\x10\x01\x18\x01"]).await;
        let status = Status::from(ProtocolError::NodeIsNotLeader);
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

#[test]
fn test_public_rpc_server_get_notifications_not_leader() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, Some("cluster-a"), false).await;
        let client = server.public();
        let path = "/io.oxia.proto.v1.OxiaClient/GetNotifications";
        let (response, _send) = start(&client, path, &[], &[b""]).await;
        let status = Status::from(ProtocolError::NodeIsNotLeader);
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

#[test]
fn test_public_rpc_server_sessions_not_leader() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, Some("cluster-a"), false).await;
        let client = server.public();
        let status = Status::from(ProtocolError::NodeIsNotLeader);
        let calls: [(&str, &[u8]); 3] = [
            ("CreateSession", b""),
            // SessionHeartbeat{SessionId: 5}
            ("KeepAlive", b"\x10\x05"),
            ("CloseSession", b""),
        ];
        for (name, message) in calls {
            let path = format!("/io.oxia.proto.v1.OxiaClient/{name}");
            let (response, _send) = start(&client, &path, &[], &[message]).await;
            assert_eq!(answer(response).await, expected(&[], &status), "{name}");
        }
    });
}

/// A call whose shard no slot runs, and whose message doesn't decode, gets
/// `Internal`, as Go decodes the message before its handler.
#[test]
fn test_services_call_decodes_the_message_before_the_shard() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, Some("cluster-a"), false).await;
        let (public, internal, id) = (server.public(), server.internal(), [ID]);
        let cases = [
            // The shard 5, then a get that isn't a message
            (&public, READ, &[][..], b"\x08\x05\x10\x00"),
            // The shard 5, then a term that isn't a varint
            (&internal, FREEZE_SHARD, &id, b"\x10\x05\x1a\x00"),
        ];
        for (client, path, fields, message) in cases {
            let (response, _send) = start(client, path, fields, &[message]).await;
            let (_, (code, _, details)) = answer(response).await;
            assert_eq!((code.as_str(), details), ("13", None), "{path}");
        }
    });
}

/// A call that fails before the router finds its shard gets the status of
/// the failure: of the transport, which finds no method, or reads no request
/// message, or of the router's checks.
#[test]
fn test_services_call_answers_the_failures_before_the_shard() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, Some("cluster-a"), false).await;
        let (public, internal, id) = (server.public(), server.internal(), [ID]);
        let cases = [
            (
                &public,
                "/io.oxia.proto.v1.OxiaClient/Unknown",
                &[][..],
                "12",
            ),
            (
                &internal,
                "/replication.OxiaCoordination/Unknown",
                &id,
                "12",
            ),
            // A unary call without its request message
            (&public, READ, &[], "13"),
            (&internal, FREEZE_SHARD, &id, "13"),
            // A stream of writes without its shard, which Go answers with its
            // error as is
            (&public, WRITE_STREAM, &[], "2"),
        ];
        for (client, path, fields, code) in cases {
            let (response, _send) = start(client, path, fields, &[]).await;
            let (_, (answered, _, _)) = answer(response).await;
            assert_eq!(answered, code, "{path}");
        }
    });
}

/// The first call of an instance to a slot may come before the slot knows
/// which instance the server is bound to: it hears it with the slot of the
/// shard, and answers as one that knew.
#[test]
fn test_internal_service_call_learns_the_instance_with_its_first_call() {
    on_one_slot_and_two(|runtime, slots| async move {
        let wrong_id = ("instance-id", "cluster-b");
        let not_member = expected(&[], &ProtocolError::NodeIsNotMember.into());
        // Each call is the first of a server
        let first = async |path, fields: &[(&str, &str)], message: &[u8]| {
            let server = TestServer::start(&runtime, slots, Some("cluster-a"), false).await;
            let (response, _send) = start(&server.internal(), path, fields, &[message]).await;
            let answer = answer(response).await;
            server.server.close().await.unwrap();
            answer
        };
        assert_eq!(first(GET_STATUS, &[ID], b"\x08\x05").await, not_member);
        // NewTermRequest{Namespace: "default", Shard: 5, Term: 1}
        let new_term = b"\x0a\x07default\x10\x05\x18\x01";
        assert_eq!(first(NEW_TERM, &[ID], new_term).await.1.0, "0");
        for path in [GET_STATUS, NEW_TERM] {
            let (_, (code, ..)) = first(path, &[wrong_id], b"\x10\x05").await;
            assert_eq!(code, "7", "{path}");
            let (_, (code, ..)) = first(path, &[], b"\x10\x05").await;
            assert_eq!(code, "16", "{path}");
        }
    });
}

/// A call of another instance changes nothing: the shard that it would open
/// has no slot after it.
#[test]
fn test_internal_service_call_of_another_instance_opens_nothing() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, Some("cluster-a"), false).await;
        let client = server.internal();
        let wrong_id = [("instance-id", "cluster-b")];
        let (response, _send) = start(&client, NEW_TERM, &wrong_id, &[b"\x10\x05"]).await;
        assert_eq!(answer(response).await.1.0, "7");
        let (response, _send) = start(&client, GET_STATUS, &[ID], &[b"\x08\x05"]).await;
        let not_member = Status::from(ProtocolError::NodeIsNotMember);
        assert_eq!(answer(response).await, expected(&[], &not_member));
    });
}

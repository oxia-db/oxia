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
use oxia_proto::io::oxia::proto::v1::ShardAssignments;

use oxia_dsapi::test_client::{Client, answer, expected, start, start_open};
use oxia_rt::Runtime;

use super::fixtures::{
    FREEZE_SHARD, GET_INFO, GET_SHARD_ASSIGNMENTS, GET_STATUS, ID, NEW_TERM, PUSH, Push, READ,
    REPLICATE, SEND_SNAPSHOT, TRUNCATE, TestServer, WRITE, WRITE_STREAM, assignments,
    on_one_slot_and_two, run,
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
        for name in ["GetNotifications", "GetSequenceUpdates"] {
            let path = format!("/io.oxia.proto.v1.OxiaClient/{name}");
            let (response, _send) = start(&client, &path, &[], &[b""]).await;
            let status = Status::from(ProtocolError::NodeIsNotLeader);
            assert_eq!(answer(response).await, expected(&[], &status), "{name}");
        }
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
            (&internal, TRUNCATE, &id, b"\x10\x05\x1a\x00"),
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

/// Starts a server that checks the authorities, and allows `a:1`, the one of
/// the client, alone.
async fn start_allowing(runtime: &Runtime) -> TestServer {
    let server = TestServer::start(runtime, 2, Some("cluster-a"), true).await;
    let version = ShardAssignments {
        allowed_authorities: vec![b"a:1".to_vec()],
        ..assignments(&[("default", &[(1, "server1")])])
    };
    Push::start(runtime, &server).await.send(&version).await;
    server
}

/// The code and the message of the refusal of a call to the public port,
/// through a client that names `authority`.
async fn refusal(
    server: &TestServer,
    authority: &str,
    path: &str,
    message: &[u8],
) -> (String, String) {
    let client = server.public().with_authority(authority);
    let (response, _send) = start(&client, path, &[], &[message]).await;
    let (_, (code, message, _)) = answer(response).await;
    (code, message)
}

/// Not `NodeIsNotLeader`.
#[test]
fn test_resolve_leader_validates_authority_before_leader_lookup() {
    run(|runtime| async move {
        let server = start_allowing(&runtime).await;
        let (code, message) = refusal(&server, "wrong-host:6648", WRITE, b"\x08\x01").await;
        assert_eq!(code, "7");
        assert_eq!(message, r#"oxia: unexpected authority "wrong-host:6648""#);
        assert_eq!(refusal(&server, "a:1", WRITE, b"\x08\x01").await.0, "10");
    });
}

#[test]
fn test_get_shard_assignments_validates_authority() {
    run(|runtime| async move {
        let server = start_allowing(&runtime).await;
        let refused = refusal(&server, "wrong-host:6648", GET_SHARD_ASSIGNMENTS, b"").await;
        assert_eq!(refused.0, "7");
    });
}

#[test]
fn test_validate_authority_skipped_when_disabled() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 1, Some("cluster-a"), false).await;
        // `NodeIsNotLeader`, from the handler
        let refused = refusal(&server, "wrong-host:6648", WRITE, b"\x08\x01").await;
        assert_eq!(refused.0, "10");
    });
}

/// The checks of the ports come before the message is decoded.
#[test]
fn test_services_check_a_call_before_its_message() {
    run(|runtime| async move {
        let server = start_allowing(&runtime).await;
        for message in [&b"\xff"[..], b""] {
            let refused = refusal(&server, "wrong-host:6648", WRITE, message).await;
            assert_eq!(refused.0, "7", "{message:?}");
        }
        assert_eq!(refusal(&server, "a:1", WRITE, b"\xff").await.0, "13");
        let no_shard = ("3".to_owned(), "shard id is required".to_owned());
        assert_eq!(refusal(&server, "a:1", WRITE, b"").await, no_shard);

        let wrong_id = [("instance-id", "cluster-b")];
        let (response, _send) = start(&server.internal(), NEW_TERM, &wrong_id, &[b"\xff"]).await;
        assert_eq!(answer(response).await.1.0, "7");
    });
}

/// The health service answers whatever authority a call names, and without the
/// id of the instance, but for `List` on the internal port: Go's check of the
/// id leaves out the two others only.
#[test]
fn test_health_is_not_checked() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 1, None, true).await;
        for (name, internal) in [("Check", "0"), ("List", "14"), ("Watch", "0")] {
            let path = format!("/grpc.health.v1.Health/{name}");
            for (client, expected) in [(server.public(), "0"), (server.internal(), internal)] {
                let (response, _send) = start(&client, &path, &[], &[b""]).await;
                if expected == "0" {
                    // A watch goes on
                    assert!(response.next().await.is_some(), "{name}");
                } else {
                    assert_eq!(response.end().await, expected, "{name}");
                }
            }
        }
    });
}

#[test]
fn test_public_rpc_server_write_stream_invalid_metadata() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 1, Some("cluster-a"), false).await;
        let cases = [
            ("no metadata", &[][..], "shard-id"),
            ("no shard", &[("namespace", "default")], "shard-id"),
            ("no namespace", &[("shard-id", "0")], "namespace"),
        ];
        assert_invalid_metadata(&server.public(), WRITE_STREAM, &cases).await;
    });
}

#[test]
fn test_internal_replicate_invalid_metadata() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 1, Some("cluster-a"), false).await;
        assert_invalid_metadata(&server.internal(), REPLICATE, &REPLICATION_METADATA).await;
    });
}

#[test]
fn test_internal_send_snapshot_invalid_metadata() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 1, Some("cluster-a"), false).await;
        assert_invalid_metadata(&server.internal(), SEND_SNAPSHOT, &REPLICATION_METADATA).await;
    });
}

/// Invalid metadata of a stream: its name, its fields, and the field that the
/// error names.
type InvalidMetadata<'a> = (&'a str, &'a [(&'a str, &'a str)], &'a str);

/// Go's of a replication stream, but for the split hash ranges.
const REPLICATION_METADATA: [InvalidMetadata<'static>; 4] = [
    ("no metadata", &[ID], "shard-id"),
    ("no shard", &[ID, ("namespace", "default")], "shard-id"),
    // The namespace is read before the term
    (
        "no namespace",
        &[ID, ("shard-id", "1"), ("term", "x")],
        "namespace",
    ),
    (
        "invalid term",
        &[
            ID,
            ("shard-id", "1"),
            ("namespace", "default"),
            ("term", "invalid"),
        ],
        "term",
    ),
];

/// Checks that the stream of `path` is refused with each of `cases`, before
/// the client sends anything.
async fn assert_invalid_metadata(client: &Client, path: &str, cases: &[InvalidMetadata<'_>]) {
    for (name, fields, field) in cases {
        let (response, _send) = start_open(client, path, fields).await;
        let (_, (code, message, _)) = answer(response).await;
        // `Unknown`
        assert_eq!(code, "2", "{name}");
        let named = format!("'{field}' metadata field");
        assert!(message.contains(&named), "{name}: {message}");
    }
}

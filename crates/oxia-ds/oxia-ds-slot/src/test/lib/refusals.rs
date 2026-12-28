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

use std::time::Duration;

use buffa::Message;
use http::HeaderMap;
use oxia_error::{Code, ProtocolError};
use oxia_proto::replication::{HandshakeRequest, HandshakeResponse, HandshakeStatus};

use super::server::{
    AUTHORITY, CREATE_SESSION, DELETE_SHARD, GET_INFO, GET_SHARD_ASSIGNMENTS, GET_STATUS,
    HANDSHAKE, HEALTH_CHECK, ID, NEW_TERM, PUSH, Port, REPLICATE, SEND_SNAPSHOT, Start, TOKEN,
    TRUNCATE, TestServer, invoke, with_server,
};

/// The shard that such a call would open has no slot after it.
#[compio::test]
async fn test_calls_of_another_instance_open_nothing() {
    with_server(Start::Bound, async |server| {
        let other = ("instance-id", "cluster-b");
        let shard = ("shard-id", "5");
        for (path, fields, code) in [
            (NEW_TERM, &[other][..], Code::PermissionDenied),
            (NEW_TERM, &[], Code::Unauthenticated),
            (REPLICATE, &[other, shard], Code::PermissionDenied),
            (REPLICATE, &[shard], Code::Unauthenticated),
            // The ctl slot refuses these
            (PUSH, &[other], Code::PermissionDenied),
            (PUSH, &[], Code::Unauthenticated),
            (GET_INFO, &[other], Code::PermissionDenied),
            (GET_INFO, &[], Code::Unauthenticated),
        ] {
            for accepting in [0, 1] {
                let refused = server.call(accepting, path, fields, b"\x10\x05").await;
                assert_eq!(refused.unwrap_err(), code, "{path}");
            }
        }
        for accepting in [0, 1] {
            let answered = server.status(accepting, 5).await;
            assert_eq!(answered.unwrap(), format!("slot {accepting} runs []"));
        }
        // Nor is it refused only where it opens the shard
        assert_eq!(server.open(1, 5).await.unwrap(), "slot 0 runs [5]");
        let refused = server.call(1, GET_STATUS, &[other], b"\x08\x05").await;
        assert_eq!(refused.unwrap_err(), Code::PermissionDenied);
    })
    .await;
}

/// Nor does such a call make a shard again that was deleted, whose slot the table keeps.
#[compio::test]
async fn test_calls_of_another_instance_make_no_deleted_shard() {
    with_server(Start::Serving, async |server| {
        let new_term = [&[0x0a, 7][..], b"default", &[0x10, 5, 0x18, 1]].concat();
        server.call(0, NEW_TERM, &[ID], &new_term).await.unwrap();
        assert!(!server.files_of(5).is_empty());
        let deleted = server.call(0, DELETE_SHARD, &[ID], &new_term).await;
        deleted.unwrap();
        assert_eq!(server.files_of(5), [""; 0]);
        for (field, code) in [
            (Some(("instance-id", "cluster-b")), Code::PermissionDenied),
            (None, Code::Unauthenticated),
        ] {
            for accepting in [0, 1] {
                let fields = field.as_slice();
                let refused = server.call(accepting, NEW_TERM, fields, &new_term).await;
                assert_eq!(refused.unwrap_err(), code);
                assert_eq!(
                    server.status(accepting, 5).await.unwrap_err(),
                    Code::Aborted
                );
            }
        }
        assert_eq!(server.files_of(5), [""; 0]);
        // Its own can
        server.call(1, NEW_TERM, &[ID], &new_term).await.unwrap();
    })
    .await;
}

/// The slot that accepts a call checks its token, and nothing does again: not the slot of the shard,
/// nor the ctl slot, across the bridge of either port.
#[compio::test]
async fn test_the_token_of_a_call_is_checked_once() {
    with_server(Start::Checking, async |server| {
        for accepting in [0, 1] {
            let opened = server.call(accepting, NEW_TERM, &[ID, TOKEN], b"\x10\x05");
            assert_eq!(opened.await.unwrap(), "slot 0 runs [5]");
            assert_eq!(server.take_checks(), 1, "by the slot {accepting}");
            for path in [GET_INFO, HEALTH_CHECK] {
                let answered = server.call(accepting, path, &[ID, TOKEN], b"").await;
                answered.unwrap();
                assert_eq!(server.take_checks(), 1, "{path}");
            }
            let client = server.client(accepting, Port::Public, AUTHORITY);
            let checked = invoke(&client, HEALTH_CHECK, &[TOKEN], b"").await;
            checked.unwrap();
            assert_eq!(server.take_checks(), 1);
        }
    })
    .await;
}

/// The ctl slot, which is held, hears nothing of such a call: the shard has no slot after it.
#[compio::test]
async fn test_calls_without_a_valid_token_reach_no_ctl_slot() {
    with_server(Start::Checking, async |server| {
        let other = (TOKEN.0, "another");
        let shard = ("shard-id", "5");
        let held = server.hold_ctl_slot().await;
        for fields in [&[ID, shard][..], &[ID, shard, other]] {
            for path in [NEW_TERM, REPLICATE, TRUNCATE, SEND_SNAPSHOT, PUSH, GET_INFO] {
                for accepting in [0, 1] {
                    let refused = server.call(accepting, path, fields, b"\x10\x05");
                    let refused = oxia_rt::timeout(Duration::from_secs(10), refused).await;
                    let refused = refused.expect("it waits for no slot").unwrap_err();
                    assert_eq!(refused, Code::Unauthenticated, "{path}");
                }
            }
        }
        drop(held);
        for accepting in [0, 1] {
            let answered = server.call(accepting, GET_STATUS, &[ID, TOKEN], b"\x08\x05");
            let expected = format!("slot {accepting} runs []");
            assert_eq!(answered.await.unwrap(), expected);
        }
    })
    .await;
}

/// A call that names no instance, for a shard that has a slot where nothing made it yet, gets the status
/// of any other, and makes nothing.
#[compio::test]
async fn test_calls_without_an_instance_make_no_shard() {
    with_server(Start::Bound, async |server| {
        server.assign(5).await;
        for accepting in [0, 1] {
            for (path, fields) in [(NEW_TERM, &[][..]), (REPLICATE, &[("shard-id", "5")])] {
                let refused = server.call(accepting, path, fields, b"\x10\x05").await;
                assert_eq!(refused.unwrap_err(), Code::Unauthenticated, "{path}");
            }
            let answered = server.status(accepting, 5).await;
            assert_eq!(answered.unwrap(), "slot 0 runs []");
        }
    })
    .await;
}

/// Before a handshake, the internal port takes the handshake and the probes
/// only. The first one binds the server, for every slot.
#[compio::test]
async fn test_internal_calls_are_refused_before_a_handshake() {
    with_server(Start::Unbound, async |server| {
        assert_uninitialized(server).await;
        let probed = server.call(0, HEALTH_CHECK, &[], b"").await;
        assert_eq!(probed.unwrap(), "\x08\x01");
        // It comes to the ctl slot, which refuses that it names no instance
        let empty = server.call(0, HANDSHAKE, &[], b"").await;
        assert_eq!(empty.unwrap_err(), Code::InvalidArgument);
        assert_uninitialized(server).await;

        // The slot 0 accepts the handshake, and the slot 1 the first call after it
        server.bind().await;
        for accepting in [1, 0] {
            let opened = server.open(accepting, 1).await;
            assert_eq!(opened.unwrap(), "slot 0 runs [1]");
        }
    })
    .await;
}

/// Checks that each slot refuses the calls of the cluster as those of a server that nothing has bound.
async fn assert_uninitialized(server: &TestServer) {
    for accepting in [0, 1] {
        let client = server.client(accepting, Port::Internal, AUTHORITY);
        for path in [NEW_TERM, PUSH, GET_INFO, "/unknown"] {
            let refused = invoke(&client, path, &[ID], b"\x10\x01").await;
            let refused = ProtocolError::from_status(&refused.unwrap_err());
            assert_eq!(refused, Some(ProtocolError::NotInitialized), "{path}");
        }
    }
}

/// Checks that each slot takes the calls of the instance of [`ID`] alone, while the ctl slot, which is
/// held, answers nothing.
async fn assert_bound(server: &TestServer) {
    let _held = server.hold_ctl_slot().await;
    let other = ("instance-id", "cluster-b");
    for accepting in [0, 1] {
        let call = async |field| {
            let fields = [field];
            let answered = server.call(accepting, "/unknown", &fields, b"");
            let answered = oxia_rt::timeout(Duration::from_secs(10), answered).await;
            answered.expect("it asks no slot")
        };
        call(ID).await.unwrap();
        assert_eq!(call(other).await.unwrap_err(), Code::PermissionDenied);
    }
}

/// Once the handshake is answered, or from the start if the `MANIFEST` has the id.
#[compio::test]
async fn test_every_slot_has_the_instance_of_the_server() {
    with_server(Start::Bound, async |server| assert_bound(server).await).await;
    with_server(Start::Unbound, async |server| {
        server.bind().await;
        assert_bound(server).await;
        // A coordinator of another cluster doesn't change it
        let other = HandshakeRequest {
            instance_id: b"cluster-b".to_vec(),
            ..Default::default()
        };
        let client = server.client(1, Port::Internal, AUTHORITY);
        let message = other.encode_to_bytes();
        let answered = client
            .invoke(HANDSHAKE, message, HeaderMap::new(), None)
            .await;
        let answered = HandshakeResponse::decode_from_slice(&answered.unwrap()).unwrap();
        let refused = HandshakeStatus::HANDSHAKE_STATUS_MISMATCH;
        assert_eq!(answered.status, refused);
        assert_bound(server).await;
    })
    .await;
}

/// A handshake that can't write the `MANIFEST` fails, and binds the server on no slot.
#[compio::test]
async fn test_a_failed_handshake_binds_no_slot() {
    with_server(Start::Unbound, async |server| {
        server.break_manifest();
        let request = HandshakeRequest {
            instance_id: ID.1.into(),
            ..Default::default()
        };
        let message = request.encode_to_vec();
        server.call(0, HANDSHAKE, &[], &message).await.unwrap_err();
        assert_uninitialized(server).await;
    })
    .await;
}

/// The server closes once its context ends, before its slots hear of it. A shard that no call opened
/// before is refused as the others, rather than said to have no member here: its leader would send it
/// a snapshot.
#[compio::test]
async fn test_internal_calls_that_open_a_shard_are_refused_as_the_server_closes() {
    let shard = ("shard-id", "1");
    for (path, fields, is_open) in [
        (NEW_TERM, &[ID][..], true),
        (NEW_TERM, &[ID], false),
        (TRUNCATE, &[ID], false),
        (REPLICATE, &[ID, shard], true),
        (REPLICATE, &[ID, shard], false),
        (SEND_SNAPSHOT, &[ID, shard], false),
    ] {
        with_server(Start::Bound, async |server| {
            if is_open {
                server.open(0, 1).await.unwrap();
            }
            server.ctx.cancel();
            for accepting in [0, 1] {
                let client = server.client(accepting, Port::Internal, AUTHORITY);
                let refused = invoke(&client, path, fields, b"\x10\x01").await;
                let refused = ProtocolError::from_status(&refused.unwrap_err());
                assert_eq!(refused, Some(ProtocolError::ResourceUnavailable), "{path}");
                // It still answers what no shard has a part in
                let answered = server.call(accepting, "/unknown", &[ID], b"").await;
                answered.unwrap();
            }
        })
        .await;
    }
}

/// The calls to the public port are refused until the assignments come, and
/// then those that name an authority that isn't allowed; never the probes.
#[compio::test]
async fn test_public_calls_name_an_allowed_authority() {
    with_server(Start::Unbound, async |server| {
        let allowed = server.client(0, Port::Public, AUTHORITY);
        let other = server.client(0, Port::Public, "b:1");
        for path in [CREATE_SESSION, GET_SHARD_ASSIGNMENTS] {
            let refused = invoke(&allowed, path, &[], b"\x08\x01").await.unwrap_err();
            let message = refused.message();
            assert_eq!(refused.code(), Code::Unavailable, "{path}: {message}");
        }
        let probed = invoke(&allowed, HEALTH_CHECK, &[], b"").await;
        assert_eq!(probed.unwrap(), "\x08\x01");

        server.allow(AUTHORITY).await;
        // The slot may not have read them yet
        let answered = loop {
            match invoke(&allowed, CREATE_SESSION, &[], b"\x08\x01").await {
                Err(status) if status.code() == Code::Unavailable => {
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                }
                answered => break answered,
            }
        };
        assert_eq!(answered.unwrap(), "slot 0 runs []");
        let answered = invoke(&allowed, GET_SHARD_ASSIGNMENTS, &[], b"").await;
        assert_eq!(answered.unwrap(), "slot 0 runs []");
        let refused = invoke(&other, CREATE_SESSION, &[], b"\x08\x01")
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert_eq!(refused.message(), r#"oxia: unexpected authority "b:1""#);
        assert!(invoke(&other, HEALTH_CHECK, &[], b"").await.is_ok());
    })
    .await;
}

/// A server of a cluster takes any authority if it checks none, and notes none for its services: the
/// assignments name the leaders.
#[compio::test]
async fn test_public_calls_name_any_authority_when_it_is_not_checked() {
    with_server(Start::Bound, async |server| {
        let client = server.client(1, Port::Public, "b:1");
        let former = "/io.streamnative.oxia.proto.OxiaClient/GetShardAssignments";
        for path in [GET_SHARD_ASSIGNMENTS, former] {
            let answered = invoke(&client, path, &[], b"").await;
            assert_eq!(answered.unwrap(), "slot 1 runs []", "{path}");
        }
    })
    .await;
}

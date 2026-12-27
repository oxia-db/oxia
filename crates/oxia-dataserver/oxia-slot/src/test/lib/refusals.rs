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

use oxia_error::{Code, ProtocolError};

use super::server::{
    AUTHORITY, CREATE_SESSION, GET_INFO, GET_SHARD_ASSIGNMENTS, GET_STATUS, HANDSHAKE,
    HEALTH_CHECK, ID, NEW_TERM, PUSH, Port, REPLICATE, SEND_SNAPSHOT, Start, TRUNCATE, invoke,
    with_server,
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
        for path in [NEW_TERM, PUSH, GET_INFO, "/unknown"] {
            let refused = server.call(0, path, &[ID], b"\x10\x01").await;
            assert_eq!(refused.unwrap_err(), Code::Unavailable, "{path}");
        }
        let probed = server.call(0, HEALTH_CHECK, &[], b"").await;
        assert_eq!(probed.unwrap(), "\x08\x01");
        // It comes to the ctl slot, which refuses that it names no instance
        let empty = server.call(0, HANDSHAKE, &[], b"").await;
        assert_eq!(empty.unwrap_err(), Code::InvalidArgument);
        server.open(0, 1).await.unwrap_err();

        server.bind().await;
        for accepting in [0, 1] {
            let opened = server.open(accepting, 1).await;
            assert_eq!(opened.unwrap(), "slot 0 runs [1]");
        }
    })
    .await;
}

/// A server closes once its ctl slot stops. A shard that no call opened before is refused, rather
/// than said to have no member here: its leader would send it a snapshot.
#[compio::test]
async fn test_internal_calls_that_open_a_shard_are_refused_as_the_server_closes() {
    let shard = ("shard-id", "1");
    for (path, fields) in [
        (NEW_TERM, &[ID][..]),
        (TRUNCATE, &[ID]),
        (REPLICATE, &[ID, shard]),
        (SEND_SNAPSHOT, &[ID, shard]),
    ] {
        with_server(Start::Bound, async |server| {
            // The slot learns the instance of the server from the ctl slot
            server.call(0, "/unknown", &[ID], b"").await.unwrap();
            server.stop_ctl_slot().await;
            let client = server.client(0, Port::Internal, AUTHORITY);
            // The slot knows that the server closes when the second one comes
            for _ in 0..2 {
                let refused = invoke(&client, path, fields, b"\x10\x01").await;
                let refused = ProtocolError::from_status(&refused.unwrap_err());
                assert_eq!(refused, Some(ProtocolError::ResourceUnavailable), "{path}");
            }
            // It still answers what no shard has a part in
            server.call(0, "/unknown", &[ID], b"").await.unwrap();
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
        assert_eq!(answered.unwrap(), r#"slot 0 runs [] for Some("a:1")"#);
        let refused = invoke(&other, CREATE_SESSION, &[], b"\x08\x01")
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert_eq!(refused.message(), r#"oxia: unexpected authority "b:1""#);
        assert!(invoke(&other, HEALTH_CHECK, &[], b"").await.is_ok());
    })
    .await;
}

/// The service still gets the authority, for the call that needs it.
#[compio::test]
async fn test_public_calls_name_any_authority_when_it_is_not_checked() {
    with_server(Start::Bound, async |server| {
        let client = server.client(1, Port::Public, "b:1");
        let answered = invoke(&client, GET_SHARD_ASSIGNMENTS, &[], b"").await;
        assert_eq!(answered.unwrap(), r#"slot 1 runs [] for Some("b:1")"#);
    })
    .await;
}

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
use std::os::unix::fs::PermissionsExt;
use std::{fs, path::Path};

use oxia_error::{Code, Status};
use roble::FileFs;

use super::fixtures::{ALREADY_BOUND, BOUND, HANDSHAKE, MISMATCH, not_decoded, shake, shaken};
use crate::manifest::read_instance_id;
use crate::slots::tests::fixtures::{
    GET_STATUS, ID, TestServer, accept, answer, expected, run, start,
};

async fn written(dir: &Path) -> Option<String> {
    read_instance_id(&FileFs, dir).await.unwrap()
}

/// The server writes the id in its `MANIFEST`, and every slot takes the calls
/// that carry it. The bytes are those of Go's server.
#[test]
fn test_internal_handshake_binds_instance_id() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 3, None, accept).await;
        let (response, _send) = start(&server.internal(), GET_STATUS, &[ID], &[b"\x08\x01"]).await;
        // `ErrNotInitialized`
        assert_eq!(answer(response).await.1.0, "14");
        assert_eq!(shake(&server.internal(), "cluster-a").await, shaken(BOUND));
        assert_eq!(written(server.dir()).await.as_deref(), Some("cluster-a"));
        for _ in 0..16 {
            let (response, _send) =
                start(&server.internal(), GET_STATUS, &[ID], &[b"\x08\x01"]).await;
            // `ErrNodeIsNotMember`: the slot takes the call, and has no shard
            let not_member = Status::from(oxia_error::ProtocolError::NodeIsNotMember);
            assert_eq!(answer(response).await, expected(&[], &not_member));
        }
    });
}

#[test]
fn test_internal_handshake_returns_mismatch_for_different_instance_id() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 2, Some("cluster-a"), accept).await;
        assert_eq!(
            shake(&server.internal(), "cluster-b").await,
            shaken(MISMATCH)
        );
        assert_eq!(written(server.dir()).await.as_deref(), Some("cluster-a"));
    });
}

/// An id that isn't UTF-8 is refused too, which Go takes.
#[test]
fn test_internal_handshake_rejects_empty_instance_id() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 2, None, accept).await;
        let client = server.internal();
        let invalid = |message| expected(&[], &Status::new(Code::InvalidArgument, message));
        for (message, error) in [
            (&b""[..], invalid("instance id must not be empty")),
            // HandshakeRequest{InstanceId: "\xff"}
            (b"\x0a\x01\xff", invalid("instance id must be UTF-8")),
            (b"\xff", not_decoded()),
        ] {
            let (response, _send) = start(&client, HANDSHAKE, &[], &[message]).await;
            assert_eq!(answer(response).await, error);
        }
        assert_eq!(written(server.dir()).await, None);
    });
}

#[test]
fn test_internal_handshake_already_bound() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 2, Some("cluster-a"), accept).await;
        assert_eq!(
            shake(&server.internal(), "cluster-a").await,
            shaken(ALREADY_BOUND)
        );
    });
}

/// Go's, whose directory is read-only: the write of the `MANIFEST` fails, the
/// server isn't bound, and the next handshake binds it.
#[test]
fn test_internal_handshake_fails_to_bind_instance_id() {
    if rustix::process::geteuid().is_root() {
        return;
    }
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 2, None, accept).await;
        let client = server.internal();
        let set_mode = |mode| fs::set_permissions(server.dir(), fs::Permissions::from_mode(mode));
        set_mode(0o500).unwrap();
        let (messages, (code, message, details)) = shake(&client, "cluster-a").await;
        set_mode(0o700).unwrap();
        assert!(messages.is_empty());
        // `Unknown`
        assert_eq!(code, "2");
        assert!(message.starts_with("failed to write "), "{message}");
        assert_eq!(details, None);
        assert_eq!(written(server.dir()).await, None);
        assert_eq!(shake(&client, "cluster-a").await, shaken(BOUND));
    });
}

/// Coordinators that shake hands at once, as one takes over from the other,
/// bind the server once, to one instance.
#[test]
fn test_internal_handshake_from_several_coordinators() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 2, None, accept).await;
        let shakes = (0..8).map(|i| {
            let client = server.internal();
            let id = format!("cluster-{}", i % 2);
            runtime.spawn(async move { shake(&client, &id).await })
        });
        let mut answers = [0; 3];
        for answer in shakes.collect::<Vec<_>>() {
            let answer = answer.await;
            let statuses = [BOUND, ALREADY_BOUND, MISMATCH];
            let status = statuses.iter().position(|&status| answer == shaken(status));
            answers[status.unwrap()] += 1;
        }
        assert_eq!(answers, [1, 3, 4]);
    });
}

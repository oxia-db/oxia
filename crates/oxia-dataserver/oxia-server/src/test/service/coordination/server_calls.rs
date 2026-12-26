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

//! `Handshake`, `GetInfo` and `PushShardAssignments`, from a client to the ctl
//! slot.

use buffa::Message;
use bytes::Bytes;
use oxia_db::feature::SUPPORTED;
use oxia_error::{Code, ProtocolError, Status};
use oxia_proto::replication::HandshakeRequest;

use super::test_server::run;
use crate::error::decode_error;

/// The features that the server announces, those of its databases, as their
/// encoding lists them: their number, then a byte for each.
fn features() -> Vec<u8> {
    let bytes = |number: usize| u8::try_from(number).unwrap();
    let features = SUPPORTED.map(|feature| bytes(feature as usize));
    [&[bytes(features.len())][..], &features].concat()
}

/// The status of an answer to a handshake, as its encoding has it.
const BOUND: u8 = 1;
const ALREADY_BOUND: u8 = 2;
const MISMATCH: u8 = 3;

/// The answer to a handshake with the `status`, as Go encodes it.
fn shaken(status: u8) -> Bytes {
    [&[0x08, status, 0x12][..], &features()].concat().into()
}

/// Checks that `answer` is the status `expected`, details included.
#[track_caller]
fn assert_refused(answer: Result<Bytes, Status>, expected: &Status) {
    let status = answer.unwrap_err();
    let parts = |status: &Status| {
        let (code, message) = (status.code(), status.message().to_owned());
        (code, message, Bytes::copy_from_slice(status.details()))
    };
    assert_eq!(parts(&status), parts(expected));
}

/// The status of a call whose message is `\xff`.
fn not_decoded() -> Status {
    decode_error(HandshakeRequest::decode_from_slice(b"\xff").unwrap_err())
}

/// The first handshake binds the server, and the instance stays.
#[test]
fn test_handshake() {
    run(|server| async move {
        let ctl = server.start_ctl(None).await;
        assert_eq!(server.shake("cluster-a").await.unwrap(), shaken(BOUND));
        let again = server.shake("cluster-a").await;
        assert_eq!(again.unwrap(), shaken(ALREADY_BOUND));
        // Another instance
        for _ in 0..2 {
            let other = server.shake("cluster-b").await;
            assert_eq!(other.unwrap(), shaken(MISMATCH));
        }
        let again = server.shake("cluster-a").await;
        assert_eq!(again.unwrap(), shaken(ALREADY_BOUND));
        let logs = server.logs();
        let expected = "INFO Received Handshake request instance_id=cluster-a";
        assert_eq!(logs[0], expected);
        assert_eq!(logs.len(), 5, "{logs:?}");
        server.stop().await;
        ctl.shutdown();
        ctl.await.unwrap();
    });
}

/// An id that isn't UTF-8 is refused too, which Go takes. None of these binds
/// the server.
#[test]
fn test_handshake_refuses_an_invalid_id() {
    run(|server| async move {
        let _ctl = server.start_ctl(None).await;
        for (message, error) in [
            (
                &b""[..],
                Status::invalid_argument("instance id must not be empty"),
            ),
            // HandshakeRequest{InstanceId: "\xff"}
            (
                b"\x0a\x01\xff",
                Status::invalid_argument("instance id must be UTF-8"),
            ),
            (b"\xff", not_decoded()),
        ] {
            assert_refused(server.call("Handshake", message).await, &error);
        }
        let logs = server.logs();
        assert_eq!(
            logs,
            [
                "INFO Received Handshake request instance_id=",
                r"INFO Received Handshake request instance_id=\xff",
            ]
        );
        assert_eq!(server.shake("cluster-a").await.unwrap(), shaken(BOUND));
        server.stop().await;
    });
}

/// The write of the `MANIFEST` fails: the server isn't bound, and the next
/// handshake binds it.
#[test]
fn test_handshake_fails_to_write_the_manifest() {
    run(|server| async move {
        let _ctl = server.start_ctl(Some(1)).await;
        let status = server.shake("cluster-a").await.unwrap_err();
        assert_eq!(status.code(), Code::Unknown);
        let failed = "failed to write db/MANIFEST: ";
        assert!(status.message().starts_with(failed), "{status:?}");
        assert!(status.details().is_empty());
        let logs = server.logs();
        let logged = format!("WARN Failed to bind instance id error={failed}");
        assert!(logs[1].starts_with(&logged), "{logs:?}");
        assert_eq!(server.shake("cluster-b").await.unwrap(), shaken(BOUND));
        server.stop().await;
    });
}

/// The bytes are those of Go's server.
#[test]
fn test_get_info() {
    run(|server| async move {
        let response = server.call("GetInfo", &b""[..]).await;
        assert_eq!(response.unwrap(), [&b"\x0a"[..], &features()].concat());
        assert_refused(server.call("GetInfo", &b"\xff"[..]).await, &not_decoded());
        assert_eq!(server.logs(), ["INFO Received GetInfo request"]);
        server.stop().await;
    });
}

/// The slot applies each version, until the coordinator ends its stream.
#[test]
fn test_push_shard_assignments() {
    run(|mut server| async move {
        let _ctl = server.start_ctl(None).await;
        let push = server.push();
        for leader in ["server1", "server2"] {
            push.send_leader(leader);
            assert!(server.wait_for_leader(leader).await.is_empty());
        }
        push.send_leader("server3");
        assert_eq!(push.finish().await.unwrap(), "");
        assert!(server.wait_for_leader("server3").await.is_empty());
        assert_eq!(
            server.logs(),
            ["INFO Received shard assignment request from coordinator"]
        );
        server.stop().await;
    });
}

/// A message that doesn't decode ends the call: the messages before it are
/// applied, and those after it are not. A coordinator that goes away ends its
/// call too, and doesn't hold back the next one.
#[test]
fn test_push_shard_assignments_error() {
    run(|mut server| async move {
        let _ctl = server.start_ctl(None).await;
        let push = server.push();
        push.send_leader("server1");
        push.send(&b"\xff"[..]);
        push.send_leader("server2");
        assert_refused(push.answer().await, &not_decoded());
        assert!(server.wait_for_leader("server1").await.is_empty());
        let logs = server.logs();
        let warning = "WARN Failed to provide shards assignments updates error=status Internal \
                       (internal error): error decoding the request message: \
                       unexpected end of buffer";
        assert_eq!(logs[1..], [warning]);

        let gone = server.push();
        gone.send_leader("server3");
        assert!(server.wait_for_leader("server3").await.is_empty());
        drop(gone);
        let next = server.push();
        next.send_leader("server4");
        assert!(server.wait_for_leader("server4").await.is_empty());
        assert_eq!(next.finish().await.unwrap(), "");
        server.stop().await;
    });
}

/// The coordinator keeps its stream open: the close of the server ends it, with
/// `OK`, as it waits for a message.
#[test]
fn test_push_shard_assignments_ends_when_the_server_closes() {
    run(|mut server| async move {
        let _ctl = server.start_ctl(None).await;
        let push = server.push();
        push.send_leader("server1");
        server.wait_for_leader("server1").await;
        server.data.shutdown();
        assert_eq!(push.answer().await.unwrap(), "");
        server.stop().await;
    });
}

/// The close ends it too as it waits for the ctl slot, which here never starts.
#[test]
fn test_push_shard_assignments_ends_as_it_waits_for_the_ctl_slot() {
    run(|server| async move {
        let push = server.push();
        push.send_leader("server1");
        // The slot has read the message by the time it has answered these
        for _ in 0..3 {
            server.call("GetInfo", &b""[..]).await.unwrap();
        }
        server.data.shutdown();
        assert_eq!(push.answer().await.unwrap(), "");
        server.stop().await;
    });
}

/// Without a ctl slot, which stops with the server, the calls that it serves
/// end with `ErrResourceUnavailable`.
#[test]
fn test_calls_once_the_ctl_slot_has_stopped() {
    run(|server| async move {
        let ctl = server.start_ctl(None).await;
        ctl.shutdown();
        ctl.await.unwrap();
        let unavailable = ProtocolError::ResourceUnavailable.into();
        assert_refused(server.shake("cluster-a").await, &unavailable);
        let push = server.push();
        push.send_leader("server1");
        assert_refused(push.answer().await, &unavailable);
        server.stop().await;
    });
}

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

use oxia_error::{Code, ProtocolError};

use super::server::{
    ADD_FOLLOWER, AUTHORITY, CREATE_SESSION, DELETE_SHARD, FREEZE_SHARD, GET_INFO, GET_STATUS,
    HANDSHAKE, ID, NEW_TERM, PUSH, Port, REPLICATE, Start, WRITE, WRITE_STREAM, headers, invoke,
    with_server,
};

/// Whichever slot accepts a call, the slot of its shard serves it. A shard
/// opens on the slot with the fewest, which may be the other one.
#[compio::test]
async fn test_calls_reach_the_slot_of_their_shard() {
    with_server(Start::Bound, async |server| {
        for (accepting, shard, opened) in [
            (0, 1, "slot 0 runs [1]"),
            (0, 2, "slot 1 runs [2]"),
            (1, 3, "slot 0 runs [1, 3]"),
            (1, 4, "slot 1 runs [2, 4]"),
        ] {
            assert_eq!(server.open(accepting, shard).await.unwrap(), opened);
        }
        for accepting in [0, 1] {
            for (shard, expected) in [(1, "slot 0 runs [1, 3]"), (2, "slot 1 runs [2, 4]")] {
                assert_eq!(server.status(accepting, shard).await.unwrap(), expected);
                let public = server.client(accepting, Port::Public, AUTHORITY);
                let answered = invoke(&public, WRITE, &[], &[0x08, shard]).await;
                assert_eq!(answered.unwrap(), expected);
            }
        }
    })
    .await;
}

/// A slot asks once for a shard of another one.
#[compio::test]
async fn test_calls_find_a_shard_again_without_the_ctl_slot() {
    with_server(Start::Bound, async |server| {
        assert_eq!(server.open(1, 1).await.unwrap(), "slot 0 runs [1]");
        assert_eq!(server.status(0, 1).await.unwrap(), "slot 0 runs [1]");
        server.stop_ctl_slot().await;
        for accepting in [0, 1] {
            let answered = server.status(accepting, 1).await;
            assert_eq!(answered.unwrap(), "slot 0 runs [1]");
        }
        // Nothing can say where another shard is: the server closes
        assert_eq!(server.open(1, 2).await.unwrap_err(), Code::Unavailable);
    })
    .await;
}

/// The slot that accepts such a call serves it, and nothing opens.
#[compio::test]
async fn test_calls_that_find_no_shard_stay() {
    with_server(Start::Bound, async |server| {
        server.open(0, 1).await.unwrap();
        for (path, fields, message) in [
            // Not a method of a shard
            ("/unknown", &[ID][..], &b"\x08\x01"[..]),
            // No shard, where it is optional
            (WRITE, &[ID], b""),
            // Not decoded
            (GET_STATUS, &[ID], b"\xff"),
            // The shard of a stream is in its headers alone
            (WRITE_STREAM, &[ID], b"\x08\x01"),
            (WRITE_STREAM, &[ID, ("shard-id", "x")], b"\x08\x01"),
            // A shard that no slot runs
            (GET_STATUS, &[ID], b"\x08\x05"),
        ] {
            let answered = server.call(1, path, fields, message).await;
            assert_eq!(answered.unwrap(), "slot 1 runs []", "{path} {message:?}");
        }
    })
    .await;
}

/// A call of the coordinator for no shard goes to the ctl slot, even to a method that there isn't, but
/// not from the public port, whose calls cross only for the health.
#[compio::test]
async fn test_calls_for_the_whole_server_go_to_the_ctl_slot() {
    with_server(Start::Bound, async |server| {
        let missing = "/replication.OxiaCoordination/Missing";
        for accepting in [0, 1] {
            let info = server.call(accepting, GET_INFO, &[ID], b"").await;
            assert!(!info.unwrap().starts_with("slot"));
            let refused = server.call(accepting, missing, &[ID], b"").await;
            assert_eq!(refused.unwrap_err(), Code::Unimplemented);
            let client = server.client(accepting, Port::Public, AUTHORITY);
            for method in ["Handshake", "PushShardAssignments", "GetInfo"] {
                let path = format!("/grpc.health.v1.Health/{method}");
                let refused = invoke(&client, &path, &[ID], b"").await.unwrap_err();
                assert_eq!(refused.code(), Code::Unimplemented, "{path}");
            }
            for path in [HANDSHAKE, PUSH, GET_INFO, missing] {
                let answered = invoke(&client, path, &[ID], b"").await;
                let here = format!("slot {accepting} runs []");
                assert_eq!(answered.unwrap(), here, "{path}");
            }
        }
    })
    .await;
}

/// It is not a call for shard 0, as one with an empty message is.
#[compio::test]
async fn test_call_without_a_message_opens_nothing() {
    with_server(Start::Bound, async |server| {
        let client = server.client(0, Port::Internal, AUTHORITY);
        let call = client.open(NEW_TERM, headers(&[ID]), None);
        let call = call.await.unwrap();
        call.close_send();
        assert_eq!(call.message().await.unwrap_err().code(), Code::Internal);
        assert_eq!(server.status(0, 0).await.unwrap(), "slot 0 runs []");
        let opened = server.call(1, NEW_TERM, &[ID], b"").await;
        assert_eq!(opened.unwrap(), "slot 0 runs [0]");
    })
    .await;
}

/// The shard of the headers saves the read of the message: it routes the call,
/// even if the message names another one, for the handler to refuse.
#[compio::test]
async fn test_calls_go_to_the_shard_of_their_headers_first() {
    with_server(Start::Bound, async |server| {
        server.open(0, 1).await.unwrap();
        server.open(0, 2).await.unwrap();
        let (first, second) = ("slot 0 runs [1]", "slot 1 runs [2]");
        for (path, header, message, expected) in [
            (GET_STATUS, "1", b"\x08\x01", first),
            (GET_STATUS, "2", b"\x08\x01", second),
            // Not a number, or not even text: the message says
            (GET_STATUS, "x", b"\x08\x01", first),
            (GET_STATUS, "\u{e9}", b"\x08\x01", first),
            (WRITE_STREAM, "2", b"\x08\x01", second),
            (REPLICATE, "1", b"\x08\x02", first),
        ] {
            let fields = [ID, ("shard-id", header)];
            for accepting in [0, 1] {
                let answered = server.call(accepting, path, &fields, message).await;
                assert_eq!(answered.unwrap(), expected, "{path} {header}");
            }
        }
        // A stream opens the shard of its headers
        let fields = [ID, ("shard-id", "3")];
        let opened = server.call(1, REPLICATE, &fields, b"").await;
        assert_eq!(opened.unwrap(), "slot 0 runs [1, 3]");
    })
    .await;
}

/// A shard that was deleted opens again on its slot, though the other one has less load, and the calls
/// find it there, even those of a slot that never heard of it. Until then, they come to its slot too.
#[compio::test]
async fn test_calls_follow_a_shard_that_was_deleted() {
    // The slot 1 asks the ctl slot for it before the deletion, or only after
    for is_known in [true, false] {
        with_server(Start::Bound, async |server| {
            for shard in [1, 2, 3] {
                server.open(0, shard).await.unwrap();
            }
            if is_known {
                assert_eq!(server.status(1, 1).await.unwrap(), "slot 0 runs [1, 3]");
            }
            let deleted = server.call(0, DELETE_SHARD, &[ID], b"\x10\x01").await;
            assert_eq!(deleted.unwrap(), "slot 0 runs [3]");
            for accepting in [1, 0] {
                let answered = server.status(accepting, 1).await;
                assert_eq!(answered.unwrap(), "slot 0 runs [3]");
            }
            // It doesn't count: the slots have one shard each
            assert_eq!(server.open(1, 4).await.unwrap(), "slot 0 runs [3, 4]");
            assert_eq!(server.open(1, 1).await.unwrap(), "slot 0 runs [1, 3, 4]");
            for accepting in [0, 1] {
                let answered = server.status(accepting, 1).await;
                assert_eq!(answered.unwrap(), "slot 0 runs [1, 3, 4]");
            }
        })
        .await;
    }
}

/// Whichever slot accepts it, a call for a shard that was deleted gets what one for a shard that the
/// server never had gets.
#[compio::test]
async fn test_calls_for_a_shard_that_was_deleted_are_refused_as_for_any_other() {
    with_server(Start::Serving, async |server| {
        let message = [&[0x0a, 7][..], b"default", &[0x10, 5, 0x18, 1]].concat();
        server.call(0, NEW_TERM, &[ID], &message).await.unwrap();
        server.call(1, DELETE_SHARD, &[ID], &message).await.unwrap();
        for accepting in [0, 1] {
            let internal = server.client(accepting, Port::Internal, AUTHORITY);
            let public = server.client(accepting, Port::Public, AUTHORITY);
            for (client, path, field) in [
                (&public, WRITE, 1),
                (&public, "/io.oxia.proto.v1.OxiaClient/Read", 1),
                (&public, "/io.oxia.proto.v1.OxiaClient/List", 1),
                (&public, "/io.oxia.proto.v1.OxiaClient/RangeScan", 1),
                (&public, "/io.oxia.proto.v1.OxiaClient/KeepAlive", 1),
                (&public, CREATE_SESSION, 1),
                (&internal, GET_STATUS, 1),
                (&internal, ADD_FOLLOWER, 2),
                (&internal, FREEZE_SHARD, 2),
            ] {
                let refusal = async |shard: u8| {
                    let refused = invoke(client, path, &[ID], &[field << 3, shard]).await;
                    let refused = refused.unwrap_err();
                    let error = ProtocolError::from_status(&refused);
                    (refused.code(), refused.message().to_owned(), error)
                };
                let (deleted, unknown) = (refusal(5).await, refusal(6).await);
                assert_eq!(deleted, unknown, "{path} on the slot {accepting}");
                assert!(deleted.2.is_some(), "{path}: {deleted:?}");
            }
        }
    })
    .await;
}

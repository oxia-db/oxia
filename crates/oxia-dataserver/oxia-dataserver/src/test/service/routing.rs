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
use oxia_dsapi::test_client::{answer, expected, start};
use oxia_error::ProtocolError;

use super::fixtures::{
    ADD_FOLLOWER, DELETE_SHARD, FREEZE_SHARD, GET_STATUS, ID, READ, REMOVE_OBSERVER, TestServer,
    on_one_slot_and_two, run,
};

/// Each connection finds each shard, on whichever slot it comes to.
#[test]
fn test_calls_reach_the_slot_of_their_shard() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 4, Some("cluster-a"), false).await;
        for shard in 0..8 {
            let (_, (code, message, _)) = server.new_term(shard, shard + 10).await;
            assert_eq!(code, "0", "{message}");
        }
        for _ in 0..8 {
            for shard in 0..8_u8 {
                assert_eq!(server.term(shard).await, Ok(i64::from(shard) + 10));
            }
        }
        server.server.close().await.unwrap();
    });
}

/// The shard of the message counts: a header that names another one doesn't
/// have that one serve the call.
#[test]
fn test_calls_are_for_the_shard_of_their_message() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, Some("cluster-a"), false).await;
        server.new_term(1, 5).await;
        let client = server.internal();
        for (named, message, code) in [("1", b"\x08\x01", "0"), ("1", b"\x08\x07", "10")] {
            let fields = [ID, ("shard-id", named)];
            let (response, _send) = start(&client, GET_STATUS, &fields, &[message]).await;
            assert_eq!(answer(response).await.1.0, code);
        }
    });
}

/// A call for a shard that no slot runs is answered as Go's handler answers
/// it, from what it asks its shards director.
#[test]
fn test_internal_service_call_answers_a_shard_not_run_here_as_go() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, Some("cluster-a"), false).await;
        let client = server.internal();
        for (path, error) in [
            (ADD_FOLLOWER, ProtocolError::NodeIsNotLeader),
            (REMOVE_OBSERVER, ProtocolError::NodeIsNotLeader),
            (FREEZE_SHARD, ProtocolError::NodeIsNotLeader),
            (GET_STATUS, ProtocolError::NodeIsNotMember),
        ] {
            let message = [if path == GET_STATUS { 0x08 } else { 0x10 }, 5];
            let (response, _send) = start(&client, path, &[ID], &[&message]).await;
            assert_eq!(
                answer(response).await,
                expected(&[], &error.into()),
                "{path}"
            );
        }
        let (response, _send) = start(&server.public(), READ, &[], &[b"\x08\x05"]).await;
        assert_eq!(answer(response).await.1.0, "10");
    });
}

/// A shard that is deleted leaves its slot: the calls no longer find it, and
/// one that opens it gets a new one.
#[test]
fn test_internal_delete_shard() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, Some("cluster-a"), false).await;
        let client = server.internal();
        for round in 0..3 {
            assert_eq!(server.new_term(1, 5).await.1.0, "0", "round {round}");
            assert_eq!(server.term(1).await, Ok(5));
            // DeleteShardRequest{Namespace: "default", Shard: 1, Term: 5}
            let delete = b"\x0a\x07default\x10\x01\x18\x05";
            let (response, _send) = start(&client, DELETE_SHARD, &[ID], &[delete]).await;
            let (_, (code, message, _)) = answer(response).await;
            assert_eq!(code, "0", "{message}");
            // `ErrNodeIsNotMember`
            assert_eq!(server.term(1).await, Err("10".to_owned()));
        }
    });
}

#[test]
fn test_internal_delete_shard_invalid_term() {
    on_one_slot_and_two(|runtime, slots| async move {
        let server = TestServer::start(&runtime, slots, Some("cluster-a"), false).await;
        server.new_term(1, 5).await;
        // DeleteShardRequest{Namespace: "default", Shard: 1, Term: 4}
        let delete = b"\x0a\x07default\x10\x01\x18\x04";
        let client = server.internal();
        let (response, _send) = start(&client, DELETE_SHARD, &[ID], &[delete]).await;
        let status = ProtocolError::InvalidTerm.into();
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

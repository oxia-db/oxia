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
use buffa::Message;
use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;

use super::fixtures::{PUSH, Push, applied, assignments, leading, not_decoded, shake};
use crate::slots::tests::fixtures::{
    ID, READ, TestServer, accept, answer, expected, framed, ok, run, start, start_open,
};

/// The server applies each message until the coordinator ends its request,
/// and answers with no message, as Go does.
#[test]
fn test_internal_push_shard_assignments_accepts_matching_instance_id() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 3, Some("cluster-a"), accept).await;
        let [first, last] = ["server1", "server2"].map(|leader| leading(leader).encode_to_vec());
        let (response, _send) = start(&server.internal(), PUSH, &[ID], &[&first, &last]).await;
        assert_eq!(answer(response).await, expected(&[], &ok()));
        applied(&runtime, &server, &leading("server2")).await;
    });
}

/// Every slot checks the authorities against the assignments, and names the
/// leaders of their last version.
#[test]
fn test_push_shard_assignments_reaches_every_slot() {
    run(|runtime| async move {
        let new_shards = |_: &_| crate::slots::tests::fixtures::serving(|_, end| end.close(ok()));
        let server =
            TestServer::with_shards(&runtime, 3, Some("cluster-a"), true, new_shards).await;
        let read = async |authority: &str, shard: u8| {
            let client = server.public().with_authority(authority);
            let (response, _send) = start(&client, READ, &[], &[&[0x08, shard]]).await;
            answer(response).await
        };
        let not_initialized = expected(&[], &ProtocolError::NotInitialized.into());
        assert_eq!(read("server1:6648", 0).await, not_initialized);
        let mut push = Push::start(&runtime, &server).await;
        for leader in ["server2:6649", "server3:6649"] {
            let shards = [(0, "server1:6649"), (1, leader)];
            // The client of the fixtures names `a:1`
            let allowed = ["server1:6648", "a:1"];
            push.send(&ShardAssignments {
                allowed_authorities: allowed.map(|a| a.as_bytes().to_vec()).into(),
                ..assignments(&[("default", &shards)])
            })
            .await;
            for _ in 0..12 {
                for (shard, leader) in [(0, "server1:6649"), (1, leader)] {
                    let (_, (code, _, details)) = read("server1:6648", shard).await;
                    // `Aborted`
                    assert_eq!(code, "10");
                    let details = format!("{details:?}");
                    assert!(details.contains(leader), "{details}");
                }
                // `PermissionDenied`
                assert_eq!(read("other:6648", 0).await.1.0, "7");
            }
        }
    });
}

/// A message that doesn't decode ends the call: the messages before it are
/// applied, and those after it are not. A request that the transport fails to
/// read, as its client resets it, ends the call too, with what came before it
/// applied.
#[test]
fn test_internal_push_shard_assignments_error() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 2, Some("cluster-a"), accept).await;
        let client = server.internal();
        let (response, mut send) = start_open(&client, PUSH, &[ID]).await;
        let before = framed(&[&leading("server1").encode_to_vec()]);
        let after = framed(&[&leading("server3").encode_to_vec()]);
        send.send_data([before, framed(&[b"\xff"]), after].concat().into(), true)
            .unwrap();
        assert_eq!(answer(response).await, not_decoded());
        applied(&runtime, &server, &leading("server1")).await;

        let mut push = Push::start(&runtime, &server).await;
        push.send(&leading("server2")).await;
        push.send.cancel();
        applied(&runtime, &server, &leading("server2")).await;
        // It doesn't hold back the next one
        let mut next = Push::start(&runtime, &server).await;
        next.send(&leading("server4")).await;
    });
}

/// The coordinator keeps its stream open: the close of the server ends it,
/// with `OK`, and it doesn't hold the port. The server changes nothing after.
#[test]
fn test_push_shard_assignments_ends_when_the_server_closes() {
    run(|runtime| async move {
        let (mut server, release) = TestServer::holding(&runtime, 2, false).await;
        let idle = start_open(&server.internal(), PUSH, &[ID]).await;
        let (response, mut send) = start_open(&server.internal(), PUSH, &[ID]).await;
        let message = leading("server1").encode_to_vec();
        send.send_data(framed(&[&message]), false).unwrap();
        applied(&runtime, &server, &leading("server1")).await;
        let closing = server.closing();
        for response in [idle.0, response] {
            assert_eq!(answer(response).await, expected(&[], &ok()));
        }
        let unavailable = expected(&[], &ProtocolError::ResourceUnavailable.into());
        assert_eq!(shake(&server.internal(), "cluster-a").await, unavailable);
        release.add_permits(2);
        closing.await.unwrap();
    });
}

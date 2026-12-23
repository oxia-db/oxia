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
use std::collections::HashSet;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use oxia_error::{ProtocolError, Status};
use oxia_rt::Runtime;
use oxia_stream::stream::ShardEnd;

use crate::slots::tests::fixtures::{
    ADD_FOLLOWER, BECOME_LEADER, Client, DELETE_SHARD, FREEZE_SHARD, FakeShard, GET_STATUS, ID,
    Log, NEW_TERM, READ, REMOVE_OBSERVER, REPLICATE, SEND_SNAPSHOT, TRUNCATE, TestServer,
    WRITE_STREAM, answer, echoing, expected, ok, on_one_slot_and_two, run, serving, start,
};

/// The shards spread evenly over the slots, and a call reaches the slot of
/// its shard from any connection, by the shard of its message or of its
/// headers.
#[test]
fn test_calls_reach_the_slot_of_their_shard() {
    run(|runtime| async move {
        let threads = Arc::new(Mutex::new(vec![HashSet::new(); 8]));
        let seen = Arc::clone(&threads);
        let serve = move |_: &Runtime, shard: Rc<FakeShard>, end: ShardEnd| {
            let thread = thread::current().name().unwrap().to_owned();
            seen.lock().unwrap()[usize::try_from(shard.id).unwrap()].insert(thread);
            end.close(ok());
        };
        let server = TestServer::start(&runtime, 4, Some("cluster-a"), serve).await;
        let client = server.internal();
        for shard in 0..8 {
            let (response, _send) = start(&client, NEW_TERM, &[ID], &[&[0x10, shard]]).await;
            assert_eq!(answer(response).await, expected(&[], &ok()));
        }
        for _ in 0..8 {
            let client = server.public();
            for shard in 0..8_u8 {
                let id = shard.to_string();
                let named = [("shard-id", id.as_str()), ("namespace", "default")];
                let message = [0x08, shard];
                for fields in [&[][..], &named[..1]] {
                    let (response, _send) = start(&client, READ, fields, &[&message]).await;
                    assert_eq!(answer(response).await, expected(&[], &ok()));
                }
                let (response, _send) = start(&client, WRITE_STREAM, &named, &[]).await;
                assert_eq!(answer(response).await, expected(&[], &ok()));
            }
        }
        let threads = threads.lock().unwrap();
        assert!(
            threads.iter().all(|threads| threads.len() == 1),
            "{threads:?}"
        );
        for slot in 0..4 {
            let name = format!("data-{slot}");
            let shards = threads.iter().filter(|threads| threads.contains(&name));
            assert_eq!(shards.count(), 2, "{threads:?}");
        }
    });
}

/// The shard of the message counts: a header that names another one doesn't
/// have that one serve the call.
#[test]
fn test_calls_are_for_the_shard_of_their_message() {
    on_one_slot_and_two(|runtime, slots| async move {
        let log = Log::default();
        let server =
            TestServer::start(&runtime, slots, Some("cluster-a"), echoing(&log, ok())).await;
        server.open(1).await;
        log.take();
        let fields = [("shard-id", "1")];
        let (response, _send) = start(&server.public(), READ, &fields, &[b"\x08\x07"]).await;
        let not_leader = Status::from(ProtocolError::NodeIsNotLeader);
        assert_eq!(answer(response).await.1.0, expected(&[], &not_leader).1.0);
        assert!(log.take().is_empty());
    });
}

/// A call for a shard that no slot runs is answered as Go's handler answers
/// it, from what it asks its shards director: the methods that open the shard
/// open it.
#[test]
fn test_internal_service_call_answers_a_shard_not_run_here_as_go() {
    on_one_slot_and_two(|runtime, slots| async move {
        let log = Log::default();
        let server =
            TestServer::start(&runtime, slots, Some("cluster-a"), echoing(&log, ok())).await;
        let (client, id) = (server.internal(), ID);
        let not_leader = Status::from(ProtocolError::NodeIsNotLeader);
        let refusals = [
            (ADD_FOLLOWER, &not_leader),
            (REMOVE_OBSERVER, &not_leader),
            (FREEZE_SHARD, &not_leader),
            (GET_STATUS, &Status::from(ProtocolError::NodeIsNotMember)),
        ];
        for (path, status) in refusals {
            let message = if path == GET_STATUS {
                b"\x08\x05"
            } else {
                b"\x10\x05"
            };
            let (response, _send) = start(&client, path, &[id], &[message]).await;
            assert_eq!(answer(response).await, expected(&[], status), "{path}");
        }
        assert!(log.take().is_empty());

        for (path, shard) in [
            (NEW_TERM, 11),
            (BECOME_LEADER, 12),
            (DELETE_SHARD, 13),
            (TRUNCATE, 14),
        ] {
            let message = [0x10, shard];
            let (response, _send) = start(&client, path, &[id], &[&message]).await;
            assert_eq!(
                answer(response).await,
                expected(&[&message], &ok()),
                "{path}"
            );
        }
        for (path, shard) in [(REPLICATE, "15"), (SEND_SNAPSHOT, "16")] {
            let fields = [
                id,
                ("shard-id", shard),
                ("namespace", "default"),
                ("term", "2"),
            ];
            let (response, _send) = start(&client, path, &fields, &[]).await;
            assert_eq!(answer(response).await, expected(&[], &ok()), "{path}");
        }
        assert_eq!(
            log.take(),
            [
                "open NewTerm of 11: shard 11, term None, deadline false, x-test None",
                r#"message b"\x10\x0b""#,
                "half-close",
                "open BecomeLeader of 12: shard 12, term None, deadline false, x-test None",
                r#"message b"\x10\x0c""#,
                "half-close",
                "open DeleteShard of 13: shard 13, term None, deadline false, x-test None",
                r#"message b"\x10\r""#,
                "half-close",
                "open Truncate of 14: shard 14, term None, deadline false, x-test None",
                r#"message b"\x10\x0e""#,
                "half-close",
                "open Replicate of 15: shard 15, term Some(2), deadline false, x-test None",
                "half-close",
                "open SendSnapshot of 16: shard 16, term Some(2), deadline false, x-test None",
                "half-close",
            ]
        );
    });
}

/// Four slots, each on a thread of its own, and eight clients that open, ask
/// for and delete the same shards at once: none runs twice at once, and no
/// call waits for ever.
#[test]
fn test_calls_race_to_open_and_delete_a_shard() {
    let running: Arc<[AtomicBool; 2]> = Arc::default();
    let new_shards = move |_: &Runtime| {
        let deleting = {
            let running = Arc::clone(&running);
            move |shard: Rc<FakeShard>, end: ShardEnd| {
                if end.head().method.name != "DeleteShard" {
                    return end.close(ok());
                }
                let Some(entry) = shard.entry.take() else {
                    return end.close(ok());
                };
                running[usize::try_from(shard.id).unwrap()].store(false, Ordering::Relaxed);
                Runtime::compio()
                    .spawn(async move {
                        entry.leave().await;
                        end.close(ok());
                    })
                    .detach();
            }
        };
        let (serve, running) = (serving(deleting), Arc::clone(&running));
        move |id, entry| {
            let twice = running[usize::try_from(id).unwrap()].swap(true, Ordering::Relaxed);
            assert!(!twice, "shard {id} runs twice");
            serve(id, entry)
        }
    };
    run(|runtime| async move {
        let server =
            TestServer::with_shards(&runtime, 4, Some("cluster-a"), false, new_shards).await;
        let calls = (0..8).map(|_| runtime.spawn(open_and_delete(server.internal())));
        for call in calls.collect::<Vec<_>>() {
            call.await;
        }
        server.close().await;
    });
}

/// Opens, asks for and deletes two shards, again and again.
async fn open_and_delete(client: Client) {
    let gone = expected(&[], &ProtocolError::NodeIsNotMember.into());
    // The shard may move once more for each other client, and a call gives up
    // after a few hand-offs
    let moving = |code: &str| code == "14";
    for i in 0..200 {
        let shard = i % 2;
        for (path, field) in [(NEW_TERM, 0x10), (GET_STATUS, 0x08), (DELETE_SHARD, 0x10)] {
            let (response, _send) = start(&client, path, &[ID], &[&[field, shard]]).await;
            let answer = answer(response).await;
            if (path == GET_STATUS && answer == gone) || moving(&answer.1.0) {
                continue;
            }
            assert_eq!(answer, expected(&[], &ok()), "{path}");
        }
    }
}

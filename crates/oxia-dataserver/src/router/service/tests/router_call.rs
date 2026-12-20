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

use std::cell::Cell;
use std::future::poll_fn;
use std::iter;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Waker};
use std::time::Duration;

use bytes::Bytes;
use h2::Reason;
use h2::client::SendRequest;
use oxia_common::constant::ProtocolError;
use oxia_common::rpc::grpc::{Code, Status};
use oxia_runtime::{Runtime, Simulation};

use super::fixtures::{
    ADD_FOLLOWER, BECOME_LEADER, Core, DELETE_SHARD, FREEZE_SHARD, FakeShard, GET_STATUS, Log,
    NEW_TERM, READ, REMOVE_OBSERVER, REPLICATE, SEND_SNAPSHOT, TRUNCATE, Task, WRITE_STREAM,
    answer, connect, drop_call, echoing, expected, now_and_then, on_one_core_and_two,
    on_two_threads, pause, server, serving, simulate, spawn_all, start,
};
use crate::router::shards::Place;
use crate::router::stream::{CoreId, ShardEnd, ToShard};

/// A call for a shard that no core runs is answered as Go's handler answers
/// it, from what it asks its shards director: the methods that open the shard
/// open it.
#[test]
fn test_internal_router_call_answers_a_shard_not_run_here_as_go() {
    on_one_core_and_two(|runtime, cores| async move {
        let log = Log::default();
        let core = Core::new(
            &runtime,
            cores,
            echoing(&runtime, &log, Status::new(Code::Ok, "")),
        );
        let client = connect(&runtime, core.internal(Some("cluster-a"))).await;
        let id = ("instance-id", "cluster-a");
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
        assert!(core.state.shards.get(5).is_none());
        assert!(log.take().is_empty());

        let ok = Status::new(Code::Ok, "");
        for (path, shard) in [
            (NEW_TERM, 11),
            (BECOME_LEADER, 12),
            (DELETE_SHARD, 13),
            (TRUNCATE, 14),
        ] {
            let message = [0x10, shard];
            let (response, _send) = start(&client, path, &[id], &[&message]).await;
            assert_eq!(answer(response).await, expected(&[&message], &ok), "{path}");
        }
        for (path, shard) in [(REPLICATE, "15"), (SEND_SNAPSHOT, "16")] {
            let fields = [
                id,
                ("shard-id", shard),
                ("namespace", "default"),
                ("term", "2"),
            ];
            let (response, _send) = start(&client, path, &fields, &[]).await;
            assert_eq!(answer(response).await, expected(&[], &ok), "{path}");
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

/// A call whose shard no core runs, and whose message doesn't decode, gets
/// `Internal`, as Go decodes the message before its handler.
#[test]
fn test_router_call_decodes_the_message_before_the_shard() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let public = connect(&runtime, core.public(false)).await;
        let internal = connect(&runtime, core.internal(Some("cluster-a"))).await;
        let id = [("instance-id", "cluster-a")];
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
fn test_router_call_answers_the_failures_before_the_shard() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let public = connect(&runtime, core.public(false)).await;
        let internal = connect(&runtime, core.internal(Some("cluster-a"))).await;
        let id = [("instance-id", "cluster-a")];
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

/// A call whose shard has left the core that the router's copy names, and runs
/// on another, finds it there, whole: that core sends the call back, and the
/// control thread says where the shard is.
#[test]
fn test_router_call_follows_a_shard_that_moved() {
    let stream = [("shard-id", "5"), ("namespace", "default")];
    let calls: [(_, &[_], &[&[u8]]); 2] = [
        (READ, &[], &[b"\x08\x05"]),
        (WRITE_STREAM, &stream, &[b"a", b"b"]),
    ];
    for (path, fields, messages) in calls {
        simulate(|runtime| async move {
            let log = Log::default();
            let ok = Status::new(Code::Ok, "");
            let (cores, held) = server_behind(&runtime, echoing(&runtime, &log, ok.clone())).await;
            // Another shard takes its place, which has it go to the third core
            for shard in [6, 5] {
                cores[1].state.shards.ask(shard, true).await.unwrap();
            }
            let client = connect(&runtime, cores[0].public(false)).await;
            let (response, _send) = start(&client, path, fields, messages).await;
            runtime.sleep(Duration::from_secs(1)).await;
            assert!(log.take().is_empty());

            runtime.spawn(held).detach();
            assert_eq!(answer(response).await, expected(messages, &ok));
            let logged = log.take();
            assert!(logged[0].contains("of 5: shard 5, term None"), "{logged:?}");
            assert_eq!(logged.len(), 1 + messages.len() + 1);
            assert!(cores[2].state.shards.running(5).is_some());
        });
    }
}

/// A call whose shard has left the core that the router's copy names, and runs
/// on none, gets what Go answers.
#[test]
fn test_router_call_refuses_a_shard_that_left() {
    simulate(|runtime| async move {
        let (cores, held) = server_behind(&runtime, drop_call).await;
        let client = connect(&runtime, cores[0].internal(Some("cluster-a"))).await;
        let id = [("instance-id", "cluster-a")];
        let (response, _send) = start(&client, GET_STATUS, &id, &[b"\x08\x05"]).await;
        runtime.sleep(Duration::from_secs(1)).await;
        runtime.spawn(held).detach();
        let status = Status::from(ProtocolError::NodeIsNotMember);
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

/// A call to a shard that runs needs no control thread. One that has to ask
/// gets `ErrResourceUnavailable` without it, as the server is closing then,
/// whether it asked before or asks after.
#[test]
fn test_router_call_without_a_control_thread() {
    simulate(|runtime| async move {
        let ok = Status::new(Code::Ok, "");
        let (cores, mut tasks) = server(1, {
            let ok = ok.clone();
            serving(move |_, end| end.close(ok.clone()))
        });
        let mut control = tasks.pop().unwrap();
        spawn_all(&runtime, tasks);
        {
            let mut opened = pin!(cores[0].state.shards.ask(3, true));
            let opened = poll_fn(|cx| {
                assert!(control.as_mut().poll(cx).is_pending());
                opened.as_mut().poll(cx)
            });
            assert!(opened.await.unwrap().is_some());
        }
        let client = connect(&runtime, cores[0].internal(Some("cluster-a"))).await;
        let id = [("instance-id", "cluster-a")];
        let (before, _send) = start(&client, NEW_TERM, &id, &[b"\x10\x05"]).await;
        runtime.sleep(Duration::from_secs(1)).await;
        drop(control);
        let (after, _send) = start(&client, GET_STATUS, &id, &[b"\x08\x05"]).await;
        let unavailable = Status::from(ProtocolError::ResourceUnavailable);
        for response in [before, after] {
            assert_eq!(answer(response).await, expected(&[], &unavailable));
        }
        let (response, _send) = start(&client, GET_STATUS, &id, &[b"\x08\x03"]).await;
        assert_eq!(answer(response).await, expected(&[], &ok));
    });
}

/// Calls from three cores to a few shards, which open them, ask for them and
/// delete them, whatever the order that the tasks run in, and however late
/// each thread reads its inbox: no shard runs twice at once; a call is refused
/// only if its shard was gone at some moment of the call; none is answered by
/// a shard that had left before it; and every core ends up knowing where each
/// shard runs.
#[test]
fn test_router_call_finds_the_shards_that_come_and_go() {
    for seed in 0..300 {
        let simulation = Simulation::new(seed);
        let runtime = simulation.runtime();
        let calls = come_and_go(runtime.clone(), seed);
        let ended = simulation.block_on(runtime.timeout(Duration::from_secs(60), calls));
        assert!(ended.is_ok(), "seed {seed}: a call doesn't end");
    }
}

/// Two cores and the control thread, each on a thread of its own, where a lost
/// wake would leave a call waiting: their clients open, ask for and delete the
/// same shards, and none runs twice at once.
#[test]
fn test_router_call_between_threads() {
    let running: Arc<[AtomicBool; 2]> = Arc::default();
    let new_shard = move || {
        let (serve, running) = (
            serving(deleting(Arc::clone(&running))),
            Arc::clone(&running),
        );
        move |id, entry| {
            let twice = running[usize::try_from(id).unwrap()].swap(true, Ordering::Relaxed);
            assert!(!twice, "shard {id} runs twice");
            serve(id, entry)
        }
    };
    on_two_threads(new_shard, |runtime, core| async move {
        let client = connect(&runtime, core.internal(Some("cluster-a"))).await;
        let calls = || runtime.spawn(open_and_delete(client.clone()));
        let calls: Vec<_> = iter::repeat_with(calls).take(4).collect();
        for call in calls {
            call.await;
        }
    });
}

/// The cores of a server, whose shards serve their calls with the hook
/// `serve`, and whose first core still has the shard 5 on the second, which it
/// has left. With the task that serves the inbox of the first core, which
/// tells it, and doesn't run yet.
async fn server_behind(
    runtime: &Runtime,
    serve: impl Fn(Rc<FakeShard>, ShardEnd) + 'static,
) -> (Vec<Core>, Task) {
    let (cores, mut tasks) = server(3, serving(serve));
    let mut held = tasks.remove(0);
    spawn_all(runtime, tasks);
    for shard in [4, 5] {
        cores[1].state.shards.ask(shard, true).await.unwrap();
    }
    let mut cx = Context::from_waker(Waker::noop());
    assert!(held.as_mut().poll(&mut cx).is_pending());
    let shard = cores[1].state.shards.running(5).unwrap();
    shard.entry.take().unwrap().leave();
    runtime.sleep(Duration::from_secs(1)).await;
    assert!(matches!(
        cores[0].state.shards.get(5),
        Some(Place::There(CoreId(1)))
    ));
    (cores, held)
}

/// How many times a shard was made, and how many times it has left.
#[derive(Debug, Clone, Copy, Default)]
struct Life {
    made: u8,
    left: u8,
}

/// The lives of the shards of a server: those of 0 to 2.
type Lives = Rc<[Cell<Life>; 3]>;

/// Calls from three clients of each of three cores, whose threads read their
/// inboxes late, as that of the control thread does.
async fn come_and_go(runtime: Runtime, seed: u64) {
    let lives = Lives::default();
    let new_shard = {
        let (runtime, lives) = (runtime.clone(), Rc::clone(&lives));
        move |id: i64, entry| {
            let life = &lives[usize::try_from(id).unwrap()];
            let Life { made, left } = life.get();
            assert_eq!(made, left, "seed {seed}: shard {id} runs twice");
            let number = made + 1;
            life.set(Life { made: number, left });
            let (runtime, lives) = (runtime.clone(), Rc::clone(&lives));
            let serve = move |shard, end| {
                let live = live(runtime.clone(), Rc::clone(&lives), number, shard, end);
                runtime.spawn(live).detach();
            };
            serving(serve)(id, entry)
        }
    };
    let (cores, tasks) = server(3, new_shard);
    for task in tasks {
        runtime.spawn(now_and_then(runtime.clone(), task)).detach();
    }
    let mut clients = Vec::new();
    for core in &cores {
        let public = connect(&runtime, core.public(false)).await;
        let internal = connect(&runtime, core.internal(Some("cluster-a"))).await;
        clients.extend((0..3).map(|_| {
            let (public, internal) = (public.clone(), internal.clone());
            let calls = call_any(runtime.clone(), public, internal, Rc::clone(&lives), seed);
            runtime.spawn(calls)
        }));
    }
    for client in clients {
        client.await;
    }
    // The last letters arrive
    runtime.sleep(Duration::from_secs(1)).await;
    for (shard, life) in iter::zip(0.., &*lives) {
        let running = cores
            .iter()
            .position(|core| core.state.shards.running(shard).is_some());
        let Life { made, left } = life.get();
        assert_eq!(running.is_some(), made > left, "seed {seed}");
        for (at, core) in cores.iter().enumerate() {
            let place = core.state.shards.get(shard).map(|place| match place {
                Place::Here(_) => at,
                Place::There(CoreId(core)) => core,
            });
            assert_eq!(place, running, "seed {seed}: shard {shard} on core {at}");
        }
    }
}

/// Serves a call to `shard`, the one that was made as the `number`th of its
/// id: answers it with the number once its request ends. A call that deletes
/// the shard has it leave, unless another one does.
async fn live(runtime: Runtime, lives: Lives, number: u8, shard: Rc<FakeShard>, end: ShardEnd) {
    end.grant(1);
    while let ToShard::Message(_) = end.next().await {
        end.grant(1);
    }
    pause(&runtime).await;
    if end.head().method.name == "DeleteShard" {
        let Some(entry) = shard.entry.take() else {
            return end.close(Status::new(Code::AlreadyExists, "another call deletes it"));
        };
        pause(&runtime).await;
        lives[usize::try_from(shard.id).unwrap()].update(|life| Life {
            left: number,
            ..life
        });
        entry.leave();
    }
    // Unless the client is gone
    let _ = end.send(Bytes::from(vec![number])).await;
    end.close(Status::new(Code::Ok, ""));
}

/// Makes a few calls, one after the other, each to any method and any shard,
/// and checks each answer against the `lives` of the shard.
async fn call_any(
    runtime: Runtime,
    public: SendRequest<Bytes>,
    internal: SendRequest<Bytes>,
    lives: Lives,
    seed: u64,
) {
    let not_leader = ProtocolError::NodeIsNotLeader;
    for _ in 0..5 {
        let shard = u8::try_from(runtime.random_below(3)).unwrap();
        let (first, second) = ([0x08, shard], [0x10, shard]);
        let (client, path, messages, refusal): (_, _, &[&[u8]], _) = match runtime.random_below(6) {
            0 => (&internal, NEW_TERM, &[&second], None),
            1 => (&internal, DELETE_SHARD, &[&second], None),
            2 => (&internal, REPLICATE, &[b"a", b"b"], None),
            3 => {
                let refusal = ProtocolError::NodeIsNotMember;
                (&internal, GET_STATUS, &[&first], Some(refusal))
            }
            4 => (&public, WRITE_STREAM, &[b"a"], Some(not_leader)),
            _ => (&public, READ, &[&first], Some(not_leader)),
        };
        let id = shard.to_string();
        let fields = [
            ("instance-id", "cluster-a"),
            ("shard-id", &*id),
            ("namespace", "default"),
            ("term", "1"),
        ];
        let life = &lives[usize::from(shard)];
        let before = life.get();
        let (response, mut send) = start(client, path, &fields, messages).await;
        if runtime.random_below(8) == 0 {
            pause(&runtime).await;
            send.send_reset(Reason::CANCEL);
            continue;
        }
        let (responses, (code, message, _)) = answer(response).await;
        let after = life.get();
        let call = format!("seed {seed}: {path} of {shard}, from {before:?} to {after:?}");
        match code.as_str() {
            "0" => {
                let number = responses[0][0];
                assert!(before.left < number && number <= after.made, "{call}");
            }
            // `AlreadyExists`
            "6" => assert_eq!(path, DELETE_SHARD, "{call}"),
            _ => {
                let refusal = Status::from(refusal.expect(&call));
                let expected = expected(&[], &refusal).1;
                assert_eq!((code, message), (expected.0, expected.1), "{call}");
                let gone = before.made == before.left || before.left < after.left;
                assert!(gone, "{call}");
            }
        }
    }
}

/// A hook that ends each call with `Ok`, once a call that deletes the shard has
/// had it leave, and the `running` shards no longer have it.
fn deleting(running: Arc<[AtomicBool; 2]>) -> impl Fn(Rc<FakeShard>, ShardEnd) + 'static {
    move |shard, end| {
        if end.head().method.name == "DeleteShard"
            && let Some(entry) = shard.entry.take()
        {
            running[usize::try_from(shard.id).unwrap()].store(false, Ordering::Relaxed);
            entry.leave();
        }
        end.close(Status::new(Code::Ok, ""));
    }
}

/// Opens, asks for and deletes two shards, again and again.
async fn open_and_delete(client: SendRequest<Bytes>) {
    let ok = expected(&[], &Status::new(Code::Ok, ""));
    let gone = expected(&[], &ProtocolError::NodeIsNotMember.into());
    for i in 0..200 {
        let shard = i % 2;
        for (path, field) in [(NEW_TERM, 0x10), (GET_STATUS, 0x08), (DELETE_SHARD, 0x10)] {
            let id = [("instance-id", "cluster-a")];
            let (response, _send) = start(&client, path, &id, &[&[field, shard]]).await;
            let answer = answer(response).await;
            if path != GET_STATUS || answer != gone {
                assert_eq!(answer, ok, "{path}");
            }
        }
    }
}

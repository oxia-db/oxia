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

//! The routers serve their calls through the transport, from h2's client, to
//! fake shards, on the same core and on others.

use std::cell::{Cell, RefCell};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Waker};
use std::time::Duration;
use std::{iter, thread};

use base64::Engine;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use buffa::Message;
use h2::Reason;
use h2::client::{ResponseFuture, SendRequest};
use http::{HeaderName, HeaderValue, Request};
use oxia_common::constant::DEFAULT_NAMESPACE;
use oxia_common::rpc::grpc::{
    MAX_SEND_MESSAGE_LEN, MessageDeframer, encode_details, encode_message,
};
use oxia_common::rpc::grpc_server::serve_connection;
use oxia_proto::google::rpc::ErrorInfo;
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments,
};
use oxia_proto::replication::KeySortingType;
use oxia_runtime::{Runtime, Simulation};
use roble::sim::SimFs;
use tokio::io::duplex;
use tokio::sync::Barrier;

use super::*;
use crate::manifest::Manifest;
use crate::router::inbox::inbox;
use crate::router::no_shard::serve_coordinator;
use crate::router::shards::Entry;
use crate::router::stream::{Cancelled, CoreId, ShardEnd, ToShard};
use crate::router::table::{ShardTable, ToControl};

/// A call to a shard reaches it with its head, and the shard's answer comes
/// back.
#[test]
fn test_public_router_call_passes_a_call_to_its_shard() {
    on_one_core_and_two(|runtime, cores| async move {
        let log = Log::default();
        let core = Core::new(
            &runtime,
            cores,
            echoing(&runtime, &log, Status::new(Code::Ok, "")),
        );
        core.open(3).await;
        let client = connect(&runtime, core.public(false)).await;
        let fields = [("x-test", "v"), ("grpc-timeout", "5S")];
        let (response, _send) = start(&client, WRITE, &fields, &[b"\x08\x03"]).await;
        let answer = answer(response).await;
        assert_eq!(answer, expected(&[b"\x08\x03"], &Status::new(Code::Ok, "")));
        assert_eq!(
            log.take(),
            [
                r#"open Write of 3: shard 3, term None, deadline true, x-test Some("v")"#,
                r#"message b"\x08\x03""#,
                "half-close",
            ]
        );
    });
}

/// The status that a shard ends a call with reaches the client, with its
/// details, after the response messages.
#[test]
fn test_public_router_call_relays_the_responses_and_the_status() {
    on_one_core_and_two(|runtime, cores| async move {
        let status = Status::from(ProtocolError::SessionNotFound);
        let core = Core::new(&runtime, cores, {
            let runtime = runtime.clone();
            let status = status.clone();
            move |_, end| runtime.spawn(answer_three(end, status.clone())).detach()
        });
        core.open(0).await;
        let client = connect(&runtime, core.public(false)).await;
        let (response, _send) = start(&client, READ, &[], &[b"\x08\x00"]).await;
        let messages: [&[u8]; 3] = [b"1", b"2", b"3"];
        assert_eq!(answer(response).await, expected(&messages, &status));
    });
}

/// A stream of requests reaches its shard as the shard grants credit, and the
/// others wait in the transport.
#[test]
fn test_public_router_call_passes_requests_as_the_shard_grants_credit() {
    on_one_core_and_two(|runtime, cores| async move {
        let log = Log::default();
        let core = Core::new(&runtime, cores, {
            let (runtime, log) = (runtime.clone(), log.clone());
            move |_, end| {
                let slow = slow(runtime.clone(), log.clone(), end);
                runtime.spawn(slow).detach();
            }
        });
        core.open(4).await;
        let client = connect(&runtime, core.public(false)).await;
        let fields = [("shard-id", "4"), ("namespace", "default")];
        let messages: [&[u8]; 4] = [b"a", b"b", b"c", b"d"];
        let (response, _send) = start(&client, WRITE_STREAM, &fields, &messages).await;
        runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(log.take(), [r#"message b"a""#, r#"message b"b""#]);
        assert_eq!(
            answer(response).await,
            expected(&[], &Status::new(Code::Ok, ""))
        );
        assert_eq!(
            log.take(),
            [
                "granted",
                r#"message b"c""#,
                r#"message b"d""#,
                "half-close"
            ]
        );
    });
}

/// A client that doesn't read the responses holds its shard back, once it has
/// sent as many as grpc-go's `Send` would: those that fill the window of the
/// client, 65,535 bytes, and as many for the credit. The client gets them all
/// once it reads.
#[test]
fn test_public_router_call_holds_the_shard_back_for_a_slow_client() {
    on_one_core_and_two(|runtime, cores| async move {
        let sent = Rc::new(Cell::new(0));
        let core = Core::new(&runtime, cores, {
            let (runtime, sent) = (runtime.clone(), Rc::clone(&sent));
            move |_, end| runtime.spawn(send_twelve(sent.clone(), end)).detach()
        });
        core.open(0).await;
        let client = connect(&runtime, core.public(false)).await;
        let (response, _send) = start(&client, READ, &[], &[b"\x08\x00"]).await;
        runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(sent.get(), 8);
        let messages: Vec<_> = (0..12).map(sixteen_kib).collect();
        let messages: Vec<_> = messages.iter().map(|message| &message[..]).collect();
        let ok = Status::new(Code::Ok, "");
        assert_eq!(answer(response).await, expected(&messages, &ok));
    });
}

/// A client that resets its call cancels the stream of the shard.
#[test]
fn test_public_router_call_cancels_the_stream_when_the_client_resets() {
    on_one_core_and_two(|runtime, cores| async move {
        let log = Log::default();
        let core = Core::new(&runtime, cores, hanging(&runtime, &log));
        core.open(0).await;
        let client = connect(&runtime, core.public(false)).await;
        let (_response, mut send) = start(&client, READ, &[], &[b"\x08\x00"]).await;
        runtime.sleep(Duration::from_secs(1)).await;
        send.send_reset(Reason::CANCEL);
        runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(
            log.take(),
            [
                "open Read, deadline None",
                "message",
                "half-close",
                "cancel"
            ]
        );
    });
}

/// A call whose deadline passes cancels the stream of the shard, which knows
/// the deadline from the head of the call.
#[test]
fn test_public_router_call_cancels_the_stream_when_the_deadline_passes() {
    on_one_core_and_two(|runtime, cores| async move {
        let log = Log::default();
        let core = Core::new(&runtime, cores, hanging(&runtime, &log));
        core.open(0).await;
        let client = connect(&runtime, core.public(false)).await;
        let fields = [("grpc-timeout", "2S")];
        let (response, _send) = start(&client, READ, &fields, &[b"\x08\x00"]).await;
        let error = response.await.unwrap_err();
        assert_eq!(error.reason(), Some(Reason::CANCEL));
        runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(
            log.take(),
            [
                "open Read, deadline Some(2s)",
                "message",
                "half-close",
                "cancel"
            ]
        );
    });
}

/// A request message that fails to read ends the call with the transport's
/// status, and cancels the stream of the shard.
#[test]
fn test_public_router_call_ends_a_call_whose_request_fails_to_read() {
    on_one_core_and_two(|runtime, cores| async move {
        let log = Log::default();
        let core = Core::new(&runtime, cores, hanging(&runtime, &log));
        core.open(4).await;
        let client = connect(&runtime, core.public(false)).await;
        let fields = [("shard-id", "4"), ("namespace", "default")];
        let (response, mut send) = start_open(&client, WRITE_STREAM, &fields).await;
        // A message with the compressed flag, on a call with no encoding
        send.send_data(Bytes::from_static(b"\x01\x00\x00\x00\x01a"), true)
            .unwrap();
        let message = "compressed message on a call with no encoding";
        let status = Status::new(Code::Internal, message);
        assert_eq!(answer(response).await, expected(&[], &status));
        runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(log.take(), ["open WriteStream, deadline None", "cancel"]);
    });
}

/// A response message that fails to send ends the call with the transport's
/// status, and cancels the stream of the shard.
#[test]
fn test_public_router_call_ends_a_call_whose_response_fails_to_send() {
    on_one_core_and_two(|runtime, cores| async move {
        let log = Log::default();
        let core = Core::new(&runtime, cores, {
            let (runtime, log) = (runtime.clone(), log.clone());
            move |_, end| runtime.spawn(send_huge(log.clone(), end)).detach()
        });
        core.open(0).await;
        let client = connect(&runtime, core.public(false)).await;
        let (response, _send) = start(&client, READ, &[], &[b"\x08\x00"]).await;
        let message = "message of 2147483643 bytes is over the limit of 2147483642 bytes";
        let status = Status::new(Code::ResourceExhausted, message);
        assert_eq!(answer(response).await, expected(&[], &status));
        runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(log.take(), ["cancelled"]);
    });
}

/// A shard that drops a call without a status ends it with `Internal`.
#[test]
fn test_public_router_call_ends_a_call_that_its_shard_drops() {
    on_one_core_and_two(|runtime, cores| async move {
        let core = Core::new(&runtime, cores, drop_call);
        core.open(0).await;
        let client = connect(&runtime, core.public(false)).await;
        let (response, _send) = start(&client, READ, &[], &[b"\x08\x00"]).await;
        let status = Status::new(Code::Internal, "the shard ended the call without a status");
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

/// A call for a shard that no core runs gets `ErrNodeIsNotLeader`, with the
/// leader that the assignments name, from every method of the
/// public port, under both names of the service, as Go's `resolveLeader`
/// answers.
#[test]
fn test_public_router_call_refuses_a_shard_not_run_here() {
    on_one_core_and_two(|runtime, cores| async move {
        let core = Core::new(&runtime, cores, drop_call);
        let assignments = leading(5, "leader:6648");
        core.state.assignments.update(Arc::new(assignments.into()));
        let client = connect(&runtime, core.public(false)).await;
        let hint = LeaderHint {
            shard: 5,
            leader: "leader:6648",
        };
        let status = ProtocolError::NodeIsNotLeader.status("oxia: node is not leader", Some(hint));
        for service in [
            "io.oxia.proto.v1.OxiaClient",
            "io.streamnative.oxia.proto.OxiaClient",
        ] {
            for name in PUBLIC_ROUTED {
                let path = format!("/{service}/{name}");
                let (fields, messages): (&[_], &[&[u8]]) = if name == "WriteStream" {
                    (&[("shard-id", "5"), ("namespace", "default")], &[])
                } else {
                    (&[], &[b"\x08\x05"])
                };
                let (response, _send) = start(&client, &path, fields, messages).await;
                assert_eq!(answer(response).await, expected(&[], &status), "{path}");
            }
        }
        assert!(core.state.shards.get(5).is_none());
    });
}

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

#[test]
fn test_internal_get_info_rejected_while_uninitialized() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.internal(None)).await;
        let (response, _send) = start(&client, GET_INFO, &[], &[b""]).await;
        let (_, (code, _, _)) = answer(response).await;
        assert_eq!(code, "14");
    });
}

#[test]
fn test_internal_protected_rpc_rejected_while_uninitialized() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.internal(None)).await;
        let path = "/replication.OxiaCoordination/PushShardAssignments";
        let (response, _send) = start(&client, path, &[], &[]).await;
        let (_, (code, _, _)) = answer(response).await;
        assert_eq!(code, "14");
    });
}

#[test]
fn test_internal_replicate_rejects_wrong_instance_id() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.internal(Some("cluster-a"))).await;
        // The client doesn't end its request: the router answers first
        let (response, _send) =
            start_open(&client, REPLICATE, &[("instance-id", "cluster-b")]).await;
        let (_, (code, _, _)) = answer(response).await;
        assert_eq!(code, "7");
    });
}

#[test]
fn test_internal_freeze_shard_get_leader_error() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.internal(Some("cluster-a"))).await;
        let id = ("instance-id", "cluster-a");
        // FreezeShardRequest{Shard: 1, Term: 1}
        let (response, _send) = start(&client, FREEZE_SHARD, &[id], &[b"\x10\x01\x18\x01"]).await;
        let status = Status::from(ProtocolError::NodeIsNotLeader);
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

#[test]
fn test_public_rpc_server_get_notifications_not_leader() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.public(false)).await;
        let path = "/io.oxia.proto.v1.OxiaClient/GetNotifications";
        let (response, _send) = start(&client, path, &[], &[b""]).await;
        let status = Status::from(ProtocolError::NodeIsNotLeader);
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

#[test]
fn test_public_rpc_server_sessions_not_leader() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.public(false)).await;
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

const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";
const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
const GET_INFO: &str = "/replication.OxiaCoordination/GetInfo";
const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";
const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";
const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";

/// The methods of the public port that are for a shard.
const PUBLIC_ROUTED: [&str; 10] = [
    "Write",
    "WriteStream",
    "Read",
    "List",
    "RangeScan",
    "GetSequenceUpdates",
    "GetNotifications",
    "CreateSession",
    "KeepAlive",
    "CloseSession",
];

/// A shard that serves its calls with a hook of the test's, and closes with
/// another.
pub(crate) struct FakeShard {
    pub(crate) id: i64,
    /// What the shard leaves by, until it does.
    entry: Cell<Option<Entry<FakeShard>>>,
    serve: Rc<dyn Fn(Rc<FakeShard>, ShardEnd)>,
    close: Rc<dyn Fn(Rc<FakeShard>) -> Task>,
}

impl Shard for FakeShard {
    fn open(self: Rc<Self>, stream: ShardEnd) {
        let serve = Rc::clone(&self.serve);
        serve(self, stream);
    }

    fn close(self: Rc<Self>) -> impl Future<Output = ()> {
        let close = Rc::clone(&self.close);
        close(self)
    }
}

/// Makes the shards that serve their calls with the hook `serve`, and close
/// at once.
pub(crate) fn serving(
    serve: impl Fn(Rc<FakeShard>, ShardEnd) + 'static,
) -> impl Fn(i64, Entry<FakeShard>) -> FakeShard + Clone + 'static {
    serving_and_closing(serve, |_| Box::pin(async {}))
}

/// Makes the shards that serve their calls with the hook `serve`, and close
/// with the hook `close`.
pub(crate) fn serving_and_closing(
    serve: impl Fn(Rc<FakeShard>, ShardEnd) + 'static,
    close: impl Fn(Rc<FakeShard>) -> Task + 'static,
) -> impl Fn(i64, Entry<FakeShard>) -> FakeShard + Clone + 'static {
    let serve: Rc<dyn Fn(Rc<FakeShard>, ShardEnd)> = Rc::new(serve);
    let close: Rc<dyn Fn(Rc<FakeShard>) -> Task> = Rc::new(close);
    move |id, entry| FakeShard {
        id,
        entry: Cell::new(Some(entry)),
        serve: Rc::clone(&serve),
        close: Rc::clone(&close),
    }
}

/// A core of a server.
pub(in crate::router) struct Core {
    pub(in crate::router) state: Rc<CoreState<FakeShard>>,
    /// To the control thread, for what the coordinator asks.
    coordinator: Sender<CoordinatorRequest>,
    /// How many cores the server has.
    cores: usize,
}

/// The task that serves an inbox.
pub(crate) type Task = Pin<Box<dyn Future<Output = ()>>>;

impl Core {
    /// The first core of a server of `cores`, whose shards serve their calls
    /// with the hook `serve`.
    fn new(
        runtime: &Runtime,
        cores: usize,
        serve: impl Fn(Rc<FakeShard>, ShardEnd) + 'static,
    ) -> Self {
        let (mut cores, tasks) = server(cores, serving(serve));
        spawn_all(runtime, tasks);
        cores.swap_remove(0)
    }

    /// The core `core`, with its `inbox`, of the server that has the
    /// `inboxes`, and whose control thread has the inboxes `control` and
    /// `coordinator`. It makes its shards with `new_shard`. With the task that
    /// serves its inbox.
    fn with_inbox(
        core: usize,
        inbox: Inbox<ToCore>,
        inboxes: Vec<Sender<ToCore>>,
        control: Sender<ToControl>,
        coordinator: Sender<CoordinatorRequest>,
        new_shard: impl Fn(i64, Entry<FakeShard>) -> FakeShard + 'static,
    ) -> (Self, Task) {
        let core = CoreId(core);
        let cores = inboxes.len();
        let state = Rc::new(CoreState {
            shards: Shards::new(core, control, new_shard),
            streams: Streams::new(core, inboxes),
            assignments: Rc::default(),
            instance_id: Rc::default(),
        });
        let task = serve_inbox(inbox, Rc::clone(&state));
        let core = Core {
            state,
            coordinator,
            cores,
        };
        (core, Box::pin(task))
    }

    /// Opens `shard` on the last core of the server, whose others get a shard
    /// first.
    async fn open(&self, shard: i64) {
        for shard in (1000..).take(self.cores - 1).chain([shard]) {
            self.state.shards.ask(shard, true).await.unwrap();
        }
        let here = self.state.shards.running(shard).is_some();
        assert_eq!(here, self.cores == 1);
    }

    pub(in crate::router) fn public(
        &self,
        validate_authority: bool,
    ) -> Rc<PublicRouter<FakeShard>> {
        let state = Rc::clone(&self.state);
        Rc::new(PublicRouter::new(state, validate_authority))
    }

    /// The router of the port of a standalone server, with two shards.
    pub(in crate::router) fn standalone(&self) -> Rc<PublicRouter<FakeShard>> {
        let state = CoreState {
            shards: Rc::clone(&self.state.shards),
            streams: Rc::clone(&self.state.streams),
            assignments: Rc::new(ShardAssignmentsDispatcher::standalone(
                2,
                KeySortingType::UNKNOWN,
            )),
            instance_id: Rc::default(),
        };
        Rc::new(PublicRouter::new(Rc::new(state), false))
    }

    /// The router of the internal port, on a core that started bound to
    /// `instance_id`, if it has one.
    pub(in crate::router) fn internal(
        &self,
        instance_id: Option<&str>,
    ) -> Rc<InternalRouter<FakeShard>> {
        if let Some(id) = instance_id {
            self.state.instance_id.get_or_init(|| id.to_owned());
        }
        let state = Rc::clone(&self.state);
        Rc::new(InternalRouter::new(state, self.coordinator.clone()))
    }
}

/// The `n` cores of a server, which makes its shards with `new_shard`, and the
/// tasks that serve its inboxes, as [`server_on`] has them.
fn server(
    n: usize,
    new_shard: impl Fn(i64, Entry<FakeShard>) -> FakeShard + Clone + 'static,
) -> (Vec<Core>, Vec<Task>) {
    server_on(SimFs::new(), n, new_shard)
}

/// The `n` cores of a server, which has its `MANIFEST` on `fs`, and makes its
/// shards with `new_shard`. With the tasks that serve its inboxes: that of
/// each core, and the two of the control thread, for the coordinator, and, the
/// last, for the questions of the cores.
pub(in crate::router) fn server_on(
    fs: SimFs,
    n: usize,
    new_shard: impl Fn(i64, Entry<FakeShard>) -> FakeShard + Clone + 'static,
) -> (Vec<Core>, Vec<Task>) {
    let (senders, inboxes): (Vec<_>, Vec<_>) = iter::repeat_with(inbox).take(n).unzip();
    let (control, questions) = inbox();
    let (coordinator, requests) = inbox();
    let cores = iter::zip(0.., inboxes).map(|(core, inbox)| {
        let (senders, control) = (senders.clone(), control.clone());
        let coordinator = coordinator.clone();
        Core::with_inbox(
            core,
            inbox,
            senders,
            control,
            coordinator,
            new_shard.clone(),
        )
    });
    let (cores, mut tasks): (Vec<_>, Vec<_>) = cores.unzip();
    tasks.push(Box::pin(coordinator_task(fs, senders.clone(), requests)));
    tasks.push(Box::pin(control_task(senders, questions)));
    (cores, tasks)
}

/// Serves the inbox of the control thread with the `questions` of the cores,
/// whose inboxes have the `senders`.
async fn control_task(senders: Vec<Sender<ToCore>>, questions: Inbox<ToControl>) {
    let mut table = ShardTable::new(senders);
    questions.run(|letter| table.take(letter)).await;
}

/// Serves the inbox of the control thread with the `requests` of the
/// coordinator, in a server that has its `MANIFEST` on `fs`, and whose cores
/// have the inboxes of the `senders`.
async fn coordinator_task(
    fs: SimFs,
    senders: Vec<Sender<ToCore>>,
    requests: Inbox<CoordinatorRequest>,
) {
    let manifest = Manifest::open(fs, Path::new("db")).await.unwrap();
    serve_coordinator(requests, manifest, senders).await;
}

/// Runs `calls` on each of two cores, until both are done. The cores and their
/// control thread run each on a thread of its own, as compio runs it. What
/// makes the shards of a core comes from `new_shard`, on its thread.
pub(in crate::router) fn on_two_threads<N, F>(
    new_shard: impl Fn() -> N + Clone + Send + 'static,
    calls: impl Fn(Runtime, Core) -> F + Clone + Send + 'static,
) where
    N: Fn(i64, Entry<FakeShard>) -> FakeShard + 'static,
    F: Future<Output = ()>,
{
    let (senders, inboxes): (Vec<_>, Vec<_>) = iter::repeat_with(inbox).take(2).unzip();
    let (control, questions) = inbox();
    let (coordinator, requests) = inbox();
    let control_thread = thread::spawn({
        let senders = senders.clone();
        move || {
            run_compio(async move {
                let task = coordinator_task(SimFs::new(), senders.clone(), requests);
                let task = Runtime::compio().spawn(task);
                control_task(senders, questions).await;
                task.await;
            });
        }
    });
    let done = Arc::new(Barrier::new(2));
    let cores = iter::zip(0.., inboxes).map(|(core, inbox)| {
        let (senders, control) = (senders.clone(), control.clone());
        let (coordinator, done) = (coordinator.clone(), Arc::clone(&done));
        let (new_shard, calls) = (new_shard.clone(), calls.clone());
        thread::spawn(move || {
            run_compio(async move {
                let runtime = Runtime::compio();
                let (core, mut task) =
                    Core::with_inbox(core, inbox, senders, control, coordinator, new_shard());
                let mut calls = pin!(async {
                    calls(runtime.clone(), core).await;
                    // The other core's calls, which need this one
                    let limit = Duration::from_secs(60);
                    runtime.timeout(limit, done.wait()).await.unwrap();
                });
                poll_fn(|cx| {
                    assert!(task.as_mut().poll(cx).is_pending());
                    calls.as_mut().poll(cx)
                })
                .await;
            });
        })
    });
    let cores: Vec<_> = cores.collect();
    drop((control, coordinator));
    for thread in cores.into_iter().chain([control_thread]) {
        thread.join().unwrap();
    }
}

pub(in crate::router) fn spawn_all(runtime: &Runtime, tasks: Vec<Task>) {
    for task in tasks {
        runtime.spawn(task).detach();
    }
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

/// Serves an inbox with its `task`, as a thread that has other work does:
/// from time to time.
pub(in crate::router) async fn now_and_then(runtime: Runtime, mut task: Task) {
    loop {
        let mut cx = Context::from_waker(Waker::noop());
        assert!(task.as_mut().poll(&mut cx).is_pending());
        pause(&runtime).await;
    }
}

/// Leaves the other tasks some time, or none.
pub(in crate::router) async fn pause(runtime: &Runtime) {
    let pause = Duration::from_millis(runtime.random_below(4));
    runtime.sleep(pause).await;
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

/// What the fake shards did, in order.
#[derive(Debug, Clone, Default)]
struct Log(Rc<RefCell<Vec<String>>>);

impl Log {
    fn push(&self, event: impl Into<String>) {
        self.0.borrow_mut().push(event.into());
    }

    fn take(&self) -> Vec<String> {
        self.0.take()
    }
}

/// A hook that serves each call with [`echo`].
fn echoing(
    runtime: &Runtime,
    log: &Log,
    status: Status,
) -> impl Fn(Rc<FakeShard>, ShardEnd) + 'static {
    let (runtime, log) = (runtime.clone(), log.clone());
    move |shard, end| {
        let echo = echo(log.clone(), shard.id, end, status.clone());
        runtime.spawn(echo).detach();
    }
}

/// Logs the head and the frames of a call, sends back each request message,
/// and ends the call with `status` at the end of the request.
async fn echo(log: Log, id: i64, end: ShardEnd, status: Status) {
    let head = end.head();
    log.push(format!(
        "open {} of {id}: shard {}, term {:?}, deadline {}, x-test {:?}",
        head.method.name,
        head.shard,
        head.term,
        head.deadline.is_some(),
        head.metadata.get("x-test"),
    ));
    if head.method.kind.client_streaming() {
        end.grant(1);
    }
    loop {
        match end.next().await {
            ToShard::Message(message) => {
                log.push(format!("message {message:?}"));
                end.send(message).await.unwrap();
                end.grant(1);
            }
            ToShard::HalfClose => {
                log.push("half-close");
                return end.close(status);
            }
            ToShard::Cancel => unreachable!("the client waits for the answer"),
        }
    }
}

/// A hook that serves each call with [`hang`].
fn hanging(runtime: &Runtime, log: &Log) -> impl Fn(Rc<FakeShard>, ShardEnd) + 'static {
    let (runtime, log) = (runtime.clone(), log.clone());
    move |_, end| {
        let hang = hang(runtime.clone(), log.clone(), end);
        runtime.spawn(hang).detach();
    }
}

/// Logs the frames of a call, with credit for its request messages, and never
/// answers it.
async fn hang(runtime: Runtime, log: Log, end: ShardEnd) {
    let head = end.head();
    let timeout = head.deadline.map(|deadline| deadline - runtime.now());
    log.push(format!("open {}, deadline {timeout:?}", head.method.name));
    end.grant(1);
    loop {
        match end.next().await {
            ToShard::Message(_) => log.push("message"),
            ToShard::HalfClose => break log.push("half-close"),
            ToShard::Cancel => return log.push("cancel"),
        }
    }
    assert_eq!(end.next().await, ToShard::Cancel);
    log.push("cancel");
}

/// A hook that drops each call, which the shard then ends with `Internal`, or
/// that the router doesn't reach.
pub(crate) fn drop_call(_: Rc<FakeShard>, end: ShardEnd) {
    drop(end);
}

/// Answers a call with three messages and `status`.
async fn answer_three(end: ShardEnd, status: Status) {
    assert!(matches!(end.next().await, ToShard::Message(_)));
    assert_eq!(end.next().await, ToShard::HalfClose);
    for message in ["1", "2", "3"] {
        end.send(Bytes::from_static(message.as_bytes()))
            .await
            .unwrap();
    }
    end.close(status);
}

/// Answers a call with the messages [`sixteen_kib`] of 0 to 11, counting in
/// `sent` those that it has sent.
async fn send_twelve(sent: Rc<Cell<u8>>, end: ShardEnd) {
    for i in 0..12 {
        end.send(sixteen_kib(i)).await.unwrap();
        sent.set(i + 1);
    }
    end.close(Status::new(Code::Ok, ""));
}

/// The response message `i` of several: 16 KiB with its prefix of 5 bytes.
fn sixteen_kib(i: u8) -> Bytes {
    Bytes::from(vec![i; 16 * 1024 - 5])
}

/// Sends a response message over the limit of the transport, and another,
/// which waits for credit: logs that the second is cancelled.
async fn send_huge(log: Log, end: ShardEnd) {
    // Zeros, which the system maps as they are written: never
    let huge = Bytes::from(vec![0; MAX_SEND_MESSAGE_LEN + 1]);
    end.send(huge).await.unwrap();
    assert_eq!(end.send(Bytes::new()).await, Err(Cancelled));
    log.push("cancelled");
}

/// Grants credit for two request messages, then for the others after 10 s,
/// logging each, and ends the call at the end of the request.
async fn slow(runtime: Runtime, log: Log, end: ShardEnd) {
    end.grant(2);
    for _ in 0..2 {
        let ToShard::Message(message) = end.next().await else {
            unreachable!()
        };
        log.push(format!("message {message:?}"));
    }
    runtime.sleep(Duration::from_secs(10)).await;
    log.push("granted");
    end.grant(10);
    loop {
        match end.next().await {
            ToShard::Message(message) => log.push(format!("message {message:?}")),
            frame => {
                assert_eq!(frame, ToShard::HalfClose);
                log.push("half-close");
                return end.close(Status::new(Code::Ok, ""));
            }
        }
    }
}

/// The assignments of the namespace `default`, whose shard `shard` `leader`
/// leads.
fn leading(shard: i64, leader: &str) -> ShardAssignments {
    let namespace = NamespaceShardsAssignment {
        assignments: vec![ShardAssignment {
            shard,
            leader: leader.as_bytes().to_vec(),
            ..Default::default()
        }],
        ..Default::default()
    };
    ShardAssignments {
        namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
            .into_iter()
            .collect(),
        ..Default::default()
    }
}

/// Runs `test` in a simulation.
pub(in crate::router) fn simulate<F: Future>(test: impl FnOnce(Runtime) -> F) -> F::Output {
    let simulation = Simulation::new(0);
    simulation.block_on(test(simulation.runtime()))
}

/// Runs `test` in a simulation, with a server of one core, and then of two:
/// the shards that [`Core::open`] opens are on the router's core, and then on
/// the other.
fn on_one_core_and_two<F: Future<Output = ()>>(test: impl Fn(Runtime, usize) -> F) {
    for cores in [1, 2] {
        simulate(|runtime| test(runtime, cores));
    }
}

/// Runs `future` on this thread, in a runtime of compio's.
fn run_compio<F: Future>(future: F) -> F::Output {
    compio::runtime::Runtime::new().unwrap().block_on(future)
}

/// A connection of h2's client to a server of `service`.
pub(in crate::router) async fn connect<S: Service>(
    runtime: &Runtime,
    service: Rc<S>,
) -> SendRequest<Bytes> {
    let (client_io, server_io) = duplex(1 << 20);
    let served = serve_connection(runtime.clone(), server_io, service, pending());
    runtime.spawn(served).detach();
    let (client, connection) = h2::client::handshake(client_io).await.unwrap();
    runtime
        .spawn(async move {
            let _ = connection.await;
        })
        .detach();
    client
}

/// Starts a call to `path` with the headers `fields`, and sends the request
/// `messages`, which end the request.
pub(crate) async fn start(
    client: &SendRequest<Bytes>,
    path: &str,
    fields: &[(&str, &str)],
    messages: &[&[u8]],
) -> (ResponseFuture, h2::SendStream<Bytes>) {
    let (response, mut send) = start_open(client, path, fields).await;
    send.send_data(framed(messages), true).unwrap();
    (response, send)
}

/// The `messages`, each with its prefix, as they go in the body of a request.
pub(in crate::router) fn framed(messages: &[&[u8]]) -> Bytes {
    let mut body = Vec::new();
    for message in messages {
        let len = u32::try_from(message.len()).unwrap();
        body.push(0);
        body.extend_from_slice(&len.to_be_bytes());
        body.extend_from_slice(message);
    }
    Bytes::from(body)
}

/// Starts a call to `path` with the headers `fields`, and leaves its request
/// open.
pub(in crate::router) async fn start_open(
    client: &SendRequest<Bytes>,
    path: &str,
    fields: &[(&str, &str)],
) -> (ResponseFuture, h2::SendStream<Bytes>) {
    let mut client = client.clone().ready().await.unwrap();
    client.send_request(request(path, fields), false).unwrap()
}

/// The head of a call to `path` with the headers `fields`, at the authority
/// `a:1`.
pub(in crate::router) fn request(path: &str, fields: &[(&str, &str)]) -> Request<()> {
    let mut request = Request::builder()
        .method("POST")
        .uri(format!("http://a:1{path}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(())
        .unwrap();
    for &(name, value) in fields {
        let name = HeaderName::from_bytes(name.as_bytes()).unwrap();
        let value = HeaderValue::from_str(value).unwrap();
        request.headers_mut().append(name, value);
    }
    request
}

/// What a call answered: its response messages, and the code, the message
/// and the details of its status, as the headers carry them, with the details
/// decoded.
pub(crate) type Answer = (Vec<Bytes>, (String, String, Option<Details>));

/// The code and the message of a `google.rpc.Status`, and the type and the
/// `ErrorInfo` of each of its details: the metadata of an `ErrorInfo` is a
/// map, whose entries the details carry in any order.
type Details = (i32, String, Vec<(String, ErrorInfo)>);

/// The answer of a call, once it ends.
pub(crate) async fn answer(response: ResponseFuture) -> Answer {
    let (head, mut body) = response.await.unwrap().into_parts();
    let mut deframer = MessageDeframer::new(usize::MAX);
    let mut messages = Vec::new();
    while let Some(data) = body.data().await {
        let data = data.unwrap();
        body.flow_control().release_capacity(data.len()).unwrap();
        deframer.push(data);
        while let Some(message) = deframer.take_message().unwrap() {
            messages.push(message);
        }
    }
    let trailers = body.trailers().await.unwrap();
    let fields = trailers.as_ref().unwrap_or(&head.headers);
    let field = |name: &str| {
        let value = fields.get(name)?;
        Some(value.to_str().unwrap().to_owned())
    };
    let status = (
        field("grpc-status").unwrap(),
        // Decoded: grpc-compio percent-encodes spaces, and leaves out an empty one
        oxia_common::rpc::grpc::decode_message(
            field("grpc-message").unwrap_or_default().as_bytes(),
        ),
        field("grpc-status-details-bin")
            .as_deref()
            .map(decode_details),
    );
    (messages, status)
}

/// The answer of a call that sends `messages`, and ends with `status`.
pub(crate) fn expected(messages: &[&[u8]], status: &Status) -> Answer {
    let messages = messages
        .iter()
        .map(|message| Bytes::copy_from_slice(message))
        .collect();
    let code = (status.code() as i32).to_string();
    let message = encode_message(status.message()).into_owned();
    let details = encode_details(status).as_deref().map(decode_details);
    (messages, (code, message, details))
}

/// The details of a status, from the value of its `grpc-status-details-bin`.
fn decode_details(value: &str) -> Details {
    let bytes = STANDARD_NO_PAD.decode(value).unwrap();
    let status = oxia_proto::google::rpc::Status::decode_from_slice(&bytes).unwrap();
    let infos = status
        .details
        .iter()
        .map(|detail| {
            let info = ErrorInfo::decode_from_slice(&detail.value).unwrap();
            (detail.type_url.clone(), info)
        })
        .collect();
    (status.code, status.message, infos)
}

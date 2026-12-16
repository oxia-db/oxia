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

//! The tests make their calls through h2 and the routers, to a server of one
//! or more cores.

use std::cell::OnceCell;
use std::iter;
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

use h2::client::{ResponseFuture, SendRequest};
use h2::{Reason, RecvStream, SendStream};
use http::header::HOST;
use http::{HeaderValue, Uri};
use oxia_common::constant::DEFAULT_NAMESPACE;
use oxia_common::rpc::grpc::MessageDeframer;
use oxia_proto::io::oxia::proto::v1::{NamespaceShardsAssignment, ShardAssignment};
use oxia_proto::replication::KeySortingType;
use oxia_runtime::{Runtime, Simulation};
use roble::sim::SimFs;
use tracing::Level;

use super::*;
use crate::db::tests::Logs;
use crate::manifest::read_instance_id;
use crate::router::inbox::inbox;
use crate::router::service::tests::{
    Answer, Core, Task, answer, connect, drop_call, expected, framed, now_and_then, on_two_threads,
    pause, request, server_on, serving, simulate, spawn_all, start, start_open,
};
use crate::router::service::{CoreState, PublicRouter};

#[test]
fn test_get_shard_assignments_skips_authority_validation_when_disabled() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let version = ShardAssignments {
            allowed_authorities: vec![b"expected-host:6648".to_vec()],
            ..leading("server1")
        };
        Push::start(&runtime, &cores[0]).await.send(&version).await;
        // The client names `a:1`
        let mut client = Client::start(&runtime, &cores[0], "").await;
        assert_eq!(client.next().await, Some(leading("server1")));
    });
}

/// The errors of the registration, and of a message that doesn't decode.
#[test]
fn test_get_shard_assignments_converts_register_error() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let client = connect(&runtime, cores[0].public(false)).await;
        let get = async |client, message| {
            let (response, _send) = start(client, GET_SHARD_ASSIGNMENTS, &[], &[message]).await;
            answer(response).await
        };
        let status = ProtocolError::NotInitialized.into();
        assert_eq!(get(&client, b"").await, expected(&[], &status));

        let version = ShardAssignments {
            allowed_authorities: vec![b"a:1".to_vec()],
            ..leading("server1")
        };
        Push::start(&runtime, &cores[0]).await.send(&version).await;
        let validating = connect(&runtime, cores[0].public(true)).await;
        let status = ProtocolError::NamespaceNotFound.into();
        // ShardAssignmentsRequest{Namespace: "x"}
        let unknown = get(&validating, b"\x0a\x01x").await;
        assert_eq!(unknown, expected(&[], &status));
        assert_eq!(get(&client, b"\xff").await, not_decoded());
    });
}

/// Go's TestShardAssignmentDispatcher_AddClient: the coordinator and the
/// clients are on two cores.
#[test]
fn test_get_shard_assignments_sends_each_version() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 2);
        let mut push = Push::start(&runtime, &cores[0]).await;
        let first = assignments(&[("default", &[(0, "server1"), (1, "server2")])]);
        push.send(&first).await;

        // Should get the whole assignment as they arrived from controller
        let mut client = Client::start(&runtime, &cores[1], "default").await;
        assert_eq!(client.next().await, Some(first));

        let second = assignments(&[("default", &[(0, "server1"), (1, "server3")])]);
        push.send(&second).await;
        // Should get the assignment update as they arrived from controller
        assert_eq!(client.next().await, Some(second.clone()));
        drop(client);

        // Should get the whole assignment with the update applied
        let mut client = Client::start(&runtime, &cores[1], "default").await;
        assert_eq!(client.next().await, Some(second));
    });
}

/// Go's TestShardAssignmentDispatcher_MultipleNamespaces, and
/// TestShardAssignmentDispatcher_ClientAssignmentsDoNotIncludeAuthorities.
#[test]
fn test_get_shard_assignments_of_a_namespace() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 2);
        let default: &[_] = &[(0, "server0"), (1, "server1")];
        let test_ns_1: &[_] = &[(2, "server1"), (3, "server2")];
        let test_ns_2: &[_] = &[(4, "server3"), (5, "server4")];
        let version = ShardAssignments {
            allowed_authorities: vec![b"server1:6648".to_vec(), b"bootstrap:6648".to_vec()],
            ..assignments(&[
                ("default", default),
                ("test-ns-1", test_ns_1),
                ("test-ns-2", test_ns_2),
            ])
        };
        Push::start(&runtime, &cores[0]).await.send(&version).await;

        let mut client = Client::start(&runtime, &cores[1], "test-ns-1").await;
        let assigned = assignments(&[("test-ns-1", test_ns_1)]);
        assert_eq!(client.next().await, Some(assigned));
        // If namespace is not passed, it will use "default"
        let mut client = Client::start(&runtime, &cores[1], "").await;
        let assigned = assignments(&[("default", default)]);
        assert_eq!(client.next().await, Some(assigned));
        // If the namespace is not valid, we'll get an error
        let client = connect(&runtime, cores[1].public(false)).await;
        let request = ShardAssignmentsRequest {
            namespace: b"non-valid-namespace".to_vec(),
            ..Default::default()
        };
        let messages = [&request.encode_to_vec()[..]];
        let (response, _send) = start(&client, GET_SHARD_ASSIGNMENTS, &[], &messages).await;
        let status = ProtocolError::NamespaceNotFound.into();
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

#[test]
fn test_get_shard_assignments_busy_client_gets_latest_assignments() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 2);
        let mut push = Push::start(&runtime, &cores[0]).await;
        // More than the window of the client, which doesn't read them yet
        let large = leading(&"server1".repeat(10_000));
        push.send(&large).await;
        let mut client = Client::start(&runtime, &cores[1], "default").await;
        // So the core stays busy sending the next ones, and two updates arrive
        // in the meantime
        for leader in ["server2", "server3", "server4"] {
            push.send(&leading(leader)).await;
        }

        assert_eq!(client.next().await, Some(large));
        assert_eq!(client.next().await, Some(leading("server2")));
        // The client is not cut off: it gets the latest ones then
        assert_eq!(client.next().await, Some(leading("server4")));
        let next = runtime.timeout(Duration::from_secs(1), client.next());
        assert!(next.await.is_err());
    });
}

/// A client that goes away leaves the others of its core: one that waits for a
/// new version, and one that the core is sending it.
#[test]
fn test_get_shard_assignments_client_gone() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let mut push = Push::start(&runtime, &cores[0]).await;
        // More than the window of a client
        let large = leading(&"server1".repeat(10_000));
        push.send(&large).await;
        let [mut waiting, busy, mut other] = [
            Client::start(&runtime, &cores[0], "").await,
            Client::start(&runtime, &cores[0], "").await,
            Client::start(&runtime, &cores[0], "").await,
        ];
        assert_eq!(waiting.next().await.as_ref(), Some(&large));
        assert_eq!(other.next().await, Some(large));
        push.send(&leading("server2")).await;
        drop((waiting, busy));
        push.send(&leading("server3")).await;
        for leader in ["server2", "server3"] {
            assert_eq!(other.next().await, Some(leading(leader)));
        }
    });
}

/// The close of the server ends the streams, with `OK`. A client that comes
/// later gets the assignments first. The bytes are those of Go's server.
#[test]
fn test_get_shard_assignments_ends_when_the_server_closes() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let mut push = Push::start(&runtime, &cores[0]).await;
        push.send(&leading("server1")).await;
        let client = connect(&runtime, cores[0].public(false)).await;
        let (before, _send) = start(&client, GET_SHARD_ASSIGNMENTS, &[], &[b""]).await;
        settle(&runtime).await;
        cores[0].state.assignments.close();
        let (after, _send) = start(&client, GET_SHARD_ASSIGNMENTS, &[], &[b""]).await;
        let message = b"\x0a\x18\x0a\x07default\x12\x0d\x0a\x0b\x08\x01\x12\x07server1";
        for response in [before, after] {
            assert_eq!(answer(response).await, expected(&[message], &ok()));
        }
    });
}

/// A standalone server gives each client the authority that it named as the
/// leader of every shard. It refuses the one that it can't tell, with the codes
/// of Go's TestShardAssignmentDispatcher_StandaloneRegisterWithoutAuthority,
/// and TestShardAssignmentDispatcherRegisterForUpdatesInvalidAuthority.
#[test]
fn test_get_shard_assignments_of_a_standalone_server() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let state = CoreState {
            shards: Rc::clone(&cores[0].state.shards),
            streams: Rc::clone(&cores[0].state.streams),
            assignments: ShardAssignmentsDispatcher::standalone(2, KeySortingType::UNKNOWN),
            instance_id: OnceCell::new(),
        };
        let router = Rc::new(PublicRouter::new(Rc::new(state), false));
        let client = connect(&runtime, router).await;
        // A call whose authority comes in its `host`, as from a proxy of
        // HTTP/1.1's: `:authority` can't carry those that are refused
        let get = async |host: &'static [u8]| {
            let mut request = request(GET_SHARD_ASSIGNMENTS, &[]);
            *request.uri_mut() = Uri::from_static(GET_SHARD_ASSIGNMENTS);
            let host = HeaderValue::from_bytes(host).unwrap();
            request.headers_mut().insert(HOST, host);
            let mut client = client.clone().ready().await.unwrap();
            let (response, mut send) = client.send_request(request, false).unwrap();
            send.send_data(framed(&[b""]), true).unwrap();
            (response, send)
        };
        let (response, _send) = get(b"server1:6648").await;
        let mut stream = Client::of(response).await;
        let response = stream.next().await.unwrap();
        let shards = &response.namespaces[DEFAULT_NAMESPACE].assignments;
        let leaders: Vec<_> = shards.iter().map(|s| s.leader.as_slice()).collect();
        assert_eq!(leaders, [b"server1:6648"; 2]);

        // Not UTF-8, so the transport can't tell it
        let status = Status::new(Code::Internal, "oxia: authority not identified");
        let (response, _send) = get(b"\xff:1").await;
        assert_eq!(answer(response).await, expected(&[], &status));
        let message = "oxia: invalid authority address: authority address \
                       \"http://server1:6648\" must not contain a scheme";
        let status = Status::new(Code::InvalidArgument, message);
        let (response, _send) = get(b"http://server1:6648").await;
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

/// The server applies each message until the coordinator ends its request,
/// and answers with no message, as Go does.
#[test]
fn test_internal_push_shard_assignments_accepts_matching_instance_id() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 3);
        let client = connect(&runtime, cores[1].internal(Some("cluster-a"))).await;
        let [first, last] = ["server1", "server2"].map(|leader| leading(leader).encode_to_vec());
        let (response, _send) = start(&client, PUSH, &[ID], &[&first, &last]).await;
        assert_eq!(answer(response).await, expected(&[], &ok()));
        settle(&runtime).await;
        assert_eq!(leaders(&cores), ["server2"; 3]);
    });
}

/// Go's TestShardAssignmentDispatcher_Initialized,
/// TestShardAssignmentDispatcher_GetLeader, and
/// TestShardAssignmentDispatcher_HasAuthority, on each core.
#[test]
fn test_push_shard_assignments_reaches_every_core() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 3);
        let mut push = Push::start(&runtime, &cores[0]).await;
        for core in &cores {
            assert!(!core.state.assignments.initialized());
        }
        let leader = |leader: &str| Some(leader.as_bytes().to_vec());
        let allowed = ["server1:6648", "server1:6649", "bootstrap:6648"];
        let shards = [(0, "server1:6649"), (1, "server2:6649")];
        push.send(&ShardAssignments {
            allowed_authorities: allowed.map(|a| a.as_bytes().to_vec()).into(),
            ..assignments(&[("default", &shards)])
        })
        .await;
        for core in &cores {
            let assignments = &core.state.assignments;
            assert!(assignments.initialized());
            assert_eq!(assignments.leader(0), leader("server1:6649"));
            assert_eq!(assignments.leader(1), leader("server2:6649"));
            assert_eq!(assignments.leader(999), None);
            assert!(allowed.iter().all(|a| assignments.has_authority(a)));
            assert!(!assignments.has_authority("other:6648"));
        }

        // Update assignments - shard 1 moves to server3
        let shards = [(0, "server1:6649"), (1, "server3:6649")];
        push.send(&assignments(&[("default", &shards)])).await;
        for core in &cores {
            let assignments = &core.state.assignments;
            assert_eq!(assignments.leader(0), leader("server1:6649"));
            assert_eq!(assignments.leader(1), leader("server3:6649"));
        }
    });
}

/// A message that doesn't decode, or that the transport can't read, ends the
/// call: the messages before it are applied, and those after it are not.
#[test]
fn test_internal_push_shard_assignments_error() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 2);
        let client = connect(&runtime, cores[0].internal(Some("cluster-a"))).await;
        // A compressed message, on a call with no encoding
        let compressed = Bytes::from_static(b"\x01\0\0\0\0");
        let message = "compressed message on a call with no encoding";
        let unreadable = expected(&[], &Status::new(Code::Internal, message));
        for (leader, bad, error) in [
            ("server1", framed(&[b"\xff"]), not_decoded()),
            ("server2", compressed, unreadable),
        ] {
            let (response, mut send) = start_open(&client, PUSH, &[ID]).await;
            let before = framed(&[&leading(leader).encode_to_vec()]);
            let after = framed(&[&leading("server3").encode_to_vec()]);
            send.send_data([before, bad, after].concat().into(), true)
                .unwrap();
            assert_eq!(answer(response).await, error);
            settle(&runtime).await;
            assert_eq!(leaders(&cores), [leader; 2]);
        }
    });
}

/// The coordinator keeps its stream open: the close of the server ends it,
/// with `OK`, as it waits for a message, or for the control thread to apply
/// one. A push that comes later ends too, and changes nothing.
#[test]
fn test_push_shard_assignments_ends_when_the_server_closes() {
    simulate(|runtime| async move {
        let (cores, coordinator) = serve_without_the_coordinator(&runtime, 1);
        let idle = Push::start(&runtime, &cores[0]).await;
        let mut waiting = Push::start(&runtime, &cores[0]).await;
        waiting.send(&leading("server1")).await;
        cores[0].state.assignments.close();
        let mut later = Push::start(&runtime, &cores[0]).await;
        later.send(&leading("server2")).await;
        for push in [idle, waiting, later] {
            assert_eq!(answer(push.response).await, expected(&[], &ok()));
        }
        runtime.spawn(coordinator).detach();
        settle(&runtime).await;
        assert_eq!(leaders(&cores), ["server1"]);
    });
}

/// A coordinator that goes away before the control thread applies what it
/// pushed doesn't hold back the next one.
#[test]
fn test_push_shard_assignments_coordinator_gone() {
    simulate(|runtime| async move {
        let (cores, coordinator) = serve_without_the_coordinator(&runtime, 2);
        let mut gone = Push::start(&runtime, &cores[0]).await;
        gone.send(&leading("server1")).await;
        gone.send.send_reset(Reason::CANCEL);
        settle(&runtime).await;
        runtime.spawn(coordinator).detach();
        settle(&runtime).await;
        assert_eq!(leaders(&cores), ["server1"; 2]);
        let mut next = Push::start(&runtime, &cores[1]).await;
        next.send(&leading("server2")).await;
        assert_eq!(leaders(&cores), ["server2"; 2]);
    });
}

/// Two coordinators that push at once, each to a core of its own, as one does
/// that doesn't know yet that another was elected: all the cores end up with
/// the same assignments, though each reads its inbox at times of its own.
#[test]
fn test_push_shard_assignments_in_one_order() {
    for seed in 0..100 {
        let simulation = Simulation::new(seed);
        let runtime = simulation.runtime();
        simulation.block_on(async {
            let (cores, tasks) = server_on(SimFs::new(), 3, serving(drop_call));
            spawn_late(&runtime, tasks);
            let pushes = iter::zip(&cores, ["a", "b"]).map(|(core, name)| {
                runtime.spawn({
                    let (runtime, router) = (runtime.clone(), core.internal(Some("cluster-a")));
                    async move {
                        let client = connect(&runtime, router).await;
                        let (response, mut send) = start_open(&client, PUSH, &[ID]).await;
                        for i in 0..5 {
                            pause(&runtime).await;
                            let version = leading(&format!("{name}{i}")).encode_to_vec();
                            send.send_data(framed(&[&version]), i == 4).unwrap();
                        }
                        assert_eq!(answer(response).await, expected(&[], &ok()));
                    }
                })
            });
            let pushes: Vec<_> = pushes.collect();
            for push in pushes {
                push.await;
            }
            settle(&runtime).await;
            let leaders = leaders(&cores);
            assert!(["a4", "b4"].contains(&&*leaders[0]), "seed {seed}");
            assert!(leaders.iter().all(|l| *l == leaders[0]), "seed {seed}");
        });
    }
}

/// The server writes the id in its `MANIFEST`, and every core takes the calls
/// that carry it. The bytes are those of Go's server.
#[test]
fn test_internal_handshake_binds_instance_id() {
    simulate(|runtime| async move {
        let fs = SimFs::new();
        let cores = serve(&runtime, &fs, 3);
        let client = connect(&runtime, cores[1].internal(None)).await;
        assert_eq!(shake(&client, "cluster-a").await, shaken(BOUND));
        assert_eq!(instance_ids(&cores), [Some("cluster-a"); 3]);
        let written = read_instance_id(&fs, Path::new("db")).await.unwrap();
        assert_eq!(written.as_deref(), Some("cluster-a"));
    });
}

#[test]
fn test_internal_handshake_returns_mismatch_for_different_instance_id() {
    simulate(|runtime| async move {
        let cores = serve_bound(&runtime).await;
        let client = connect(&runtime, cores[0].internal(None)).await;
        assert_eq!(shake(&client, "cluster-b").await, shaken(MISMATCH));
        assert_eq!(instance_ids(&cores), [Some("cluster-a"); 2]);
    });
}

/// An id that isn't UTF-8 is refused too, which Go takes.
#[test]
fn test_internal_handshake_rejects_empty_instance_id() {
    simulate(|runtime| async move {
        let fs = SimFs::new();
        let cores = serve(&runtime, &fs, 2);
        let client = connect(&runtime, cores[0].internal(None)).await;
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
        assert_eq!(instance_ids(&cores), [None; 2]);
        let written = read_instance_id(&fs, Path::new("db")).await.unwrap();
        assert_eq!(written, None);
    });
}

#[test]
fn test_internal_handshake_already_bound() {
    simulate(|runtime| async move {
        let cores = serve_bound(&runtime).await;
        let client = connect(&runtime, cores[0].internal(None)).await;
        assert_eq!(shake(&client, "cluster-a").await, shaken(ALREADY_BOUND));
    });
}

/// Go's, whose directory is read-only: here the write of the `MANIFEST` fails.
/// No core is bound, and the next handshake binds the server.
#[test]
fn test_internal_handshake_fails_to_bind_instance_id() {
    let logs = capture_logs(Level::WARN, || {
        simulate(|runtime| async move {
            let fs = SimFs::new();
            let cores = serve(&runtime, &fs, 2);
            let client = connect(&runtime, cores[0].internal(None)).await;
            settle(&runtime).await;
            fs.fail_at(3);
            let (messages, (code, message, details)) = shake(&client, "cluster-a").await;
            assert!(messages.is_empty());
            // `Unknown`
            assert_eq!(code, "2");
            assert!(message.starts_with(WRITE_FAILED), "{message}");
            assert_eq!(details, None);
            assert_eq!(instance_ids(&cores), [None; 2]);
            fs.stop_failing();
            assert_eq!(shake(&client, "cluster-a").await, shaken(BOUND));
            assert_eq!(instance_ids(&cores), [Some("cluster-a"); 2]);
        });
    });
    let [log] = &logs[..] else { panic!("{logs:?}") };
    let logged = format!("WARN Failed to bind instance id error={WRITE_FAILED}");
    assert!(log.starts_with(&logged), "{log}");
}

/// The calls that follow a handshake carry the id, and may come to any core:
/// none refuses them, though each reads its inbox at times of its own.
#[test]
fn test_internal_handshake_binds_every_core_before_it_answers() {
    for seed in 0..100 {
        let simulation = Simulation::new(seed);
        let runtime = simulation.runtime();
        simulation.block_on(async {
            let (cores, tasks) = server_on(SimFs::new(), 3, serving(drop_call));
            spawn_late(&runtime, tasks);
            let mut clients = Vec::new();
            for core in &cores {
                clients.push(connect(&runtime, core.internal(None)).await);
            }
            assert_eq!(shake(&clients[0], "cluster-a").await, shaken(BOUND));
            for client in &clients {
                let (response, _send) = start(client, GET_INFO, &[ID], &[b""]).await;
                let (_, (code, _, _)) = answer(response).await;
                assert_eq!(code, "0", "seed {seed}");
            }
        });
    }
}

/// Two handshakes at once, each on a core of its own: one binds the server,
/// and the other finds it bound.
#[test]
fn test_internal_handshake_from_two_coordinators() {
    for seed in 0..50 {
        for (other, found) in [("cluster-a", ALREADY_BOUND), ("cluster-b", MISMATCH)] {
            let simulation = Simulation::new(seed);
            let runtime = simulation.runtime();
            simulation.block_on(async {
                let (cores, tasks) = server_on(SimFs::new(), 3, serving(drop_call));
                spawn_late(&runtime, tasks);
                let shakes = iter::zip(&cores, ["cluster-a", other]).map(|(core, id)| {
                    runtime.spawn({
                        let (runtime, router) = (runtime.clone(), core.internal(None));
                        async move {
                            let client = connect(&runtime, router).await;
                            pause(&runtime).await;
                            (id, shake(&client, id).await)
                        }
                    })
                });
                let shakes: Vec<_> = shakes.collect();
                let mut answers = Vec::new();
                for shake in shakes {
                    answers.push(shake.await);
                }
                let first = answers.iter().position(|(_, a)| *a == shaken(BOUND));
                let (id, _) = answers.remove(first.unwrap());
                assert_eq!(answers[0].1, shaken(found), "seed {seed}");
                assert_eq!(instance_ids(&cores), [Some(id); 3], "seed {seed}");
            });
        }
    }
}

/// A coordinator that goes away in the middle of its handshake, as one does
/// whose probe times out, leaves a server that is bound on every core: its
/// next handshake waits for the first one.
#[test]
fn test_internal_handshake_coordinator_gone() {
    simulate(|runtime| async move {
        let (cores, mut tasks) = server_on(SimFs::new(), 3, serving(drop_call));
        let last = tasks.remove(2);
        spawn_all(&runtime, tasks);
        let client = connect(&runtime, cores[0].internal(None)).await;
        let message = handshake_request("cluster-a");
        let (_response, mut send) = start(&client, HANDSHAKE, &[], &[&message]).await;
        settle(&runtime).await;
        assert_eq!(
            instance_ids(&cores),
            [Some("cluster-a"), Some("cluster-a"), None]
        );
        send.send_reset(Reason::CANCEL);

        let retry = runtime.spawn(async move { shake(&client, "cluster-a").await });
        settle(&runtime).await;
        assert_eq!(instance_ids(&cores)[2], None);
        runtime.spawn(last).detach();
        assert_eq!(retry.await, shaken(ALREADY_BOUND));
        assert_eq!(instance_ids(&cores), [Some("cluster-a"); 3]);
    });
}

/// The bytes are those of Go's server.
#[test]
fn test_internal_get_info_accepts_matching_instance_id() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let client = connect(&runtime, cores[0].internal(Some("cluster-a"))).await;
        let response = [&b"\x0a\x0d"[..], &FEATURES].concat();
        for (message, answered) in [
            (&b""[..], expected(&[&response], &ok())),
            (b"\xff", not_decoded()),
        ] {
            let (response, _send) = start(&client, GET_INFO, &[ID], &[message]).await;
            assert_eq!(answer(response).await, answered);
        }
    });
}

/// Without a control thread, which stops with the server, the calls that it
/// serves end with `ErrResourceUnavailable`.
#[test]
fn test_serve_internal_without_a_control_thread() {
    simulate(|runtime| async move {
        let (cores, coordinator) = serve_without_the_coordinator(&runtime, 1);
        drop(coordinator);
        let gone = expected(&[], &ProtocolError::ResourceUnavailable.into());
        let client = connect(&runtime, cores[0].internal(None)).await;
        assert_eq!(shake(&client, "cluster-a").await, gone);
        let mut push = Push::start(&runtime, &cores[0]).await;
        push.send(&leading("server1")).await;
        assert_eq!(answer(push.response).await, gone);
    });
}

/// The answer of a handshake waits for the last core to have the id. A core
/// that has stopped gets no more calls, and isn't waited for.
#[test]
fn test_serve_coordinator_binds_the_cores_in_turn() {
    simulate(|runtime| async move {
        let ((first, mut to_first), (last, mut to_last)) = (inbox(), inbox());
        let (stopped, _) = inbox();
        let (coordinator, requests) = inbox();
        let manifest = Manifest::open(SimFs::new(), Path::new("db")).await;
        let cores = vec![first, stopped, last];
        let serving = serve_coordinator(requests, manifest.unwrap(), cores);
        runtime.spawn(serving).detach();
        let (answer, mut answered) = oneshot::channel();
        coordinator.send(CoordinatorRequest::Bind {
            instance_id: "cluster-a".to_owned(),
            answer,
        });
        for to_core in [&mut to_first, &mut to_last] {
            settle(&runtime).await;
            assert!(answered.try_recv().is_err());
            let letter = to_core.next().await;
            let Some(ToCore::Bound { instance_id, done }) = letter else {
                unreachable!("{letter:?}")
            };
            assert_eq!(instance_id, "cluster-a");
            done.send(()).unwrap();
        }
        assert!(answered.await.unwrap().unwrap());
    });
}

/// What the server logs of these calls, with Go's messages. At the debug level,
/// a new version of the assignments shows its leaders and its authorities. Go's
/// log shows the version before it too, which has a line of its own.
#[test]
fn test_calls_log() {
    let version = ShardAssignments {
        allowed_authorities: vec![b"b:1".to_vec(), b"a:1".to_vec()],
        ..assignments(&[("ns", &[(3, "s3"), (2, "")]), ("default", &[(1, "s1")])])
    };
    let messages: [&[u8]; 2] = [&version.encode_to_vec(), b"\xff"];
    let make_calls = |level| {
        capture_logs(level, || {
            simulate(|runtime| async move {
                let cores = serve(&runtime, &SimFs::new(), 1);
                let client = connect(&runtime, cores[0].internal(None)).await;
                shake(&client, "cluster-a").await;
                let (response, _send) = start(&client, GET_INFO, &[ID], &[b""]).await;
                answer(response).await;
                let (response, _send) = start(&client, PUSH, &[ID], &messages).await;
                answer(response).await;
                let client = connect(&runtime, cores[0].public(false)).await;
                // ShardAssignmentsRequest{Namespace: "x\xff"}
                let messages = [&b"\x0a\x02x\xff"[..]];
                let (response, _send) = start(&client, GET_SHARD_ASSIGNMENTS, &[], &messages).await;
                answer(response).await;
            });
        })
    };
    let mut logs = vec![
        "INFO Received Handshake request instance_id=cluster-a",
        "INFO Received GetInfo request",
        "INFO Received shard assignment request from coordinator",
        "INFO Update shard assignments.",
        "WARN Failed to provide shards assignments updates error=rpc error: code = Internal \
         desc = error decoding the request message: unexpected end of buffer",
        "WARN Failed to add client for shards assignments notifications \
         error=oxia: namespace not found",
    ];
    assert_eq!(make_calls(Level::INFO), logs);
    logs[3] = "DEBUG Update shard assignments. assignments=Assignments { \
               leaders: {\"default\": {1: \"s1\"}, \"ns\": {2: \"\", 3: \"s3\"}}, \
               allowed_authorities: {\"a:1\", \"b:1\"}, .. }";
    logs.insert(5, r"DEBUG Shard assignments requests namespace=x\xff");
    assert_eq!(make_calls(Level::DEBUG), logs);
}

/// The calls for no shard, on two cores and the control thread, each on a
/// thread of its own, where a lost wake would leave a call waiting. Whichever
/// core pushes last, the last version that the clients get is its last one.
#[test]
fn test_calls_between_threads() {
    const VERSIONS: usize = 200;
    let new_shard = || serving(drop_call);
    on_two_threads(new_shard, |runtime, core| async move {
        let client = connect(&runtime, core.internal(None)).await;
        let answered = shake(&client, "cluster-a").await;
        assert!([shaken(BOUND), shaken(ALREADY_BOUND)].contains(&answered));
        let versions = (0..VERSIONS).map(|i| leading(&i.to_string()).encode_to_vec());
        let versions: Vec<_> = versions.collect();
        let versions: Vec<_> = versions.iter().map(Vec::as_slice).collect();
        let (response, _send) = start(&client, PUSH, &[ID], &versions).await;
        let reads = (0..4).map(|_| {
            runtime.spawn({
                let (runtime, router) = (runtime.clone(), core.public(false));
                async move {
                    let client = connect(&runtime, router).await;
                    // The assignments may not have arrived yet
                    let mut stream = loop {
                        let (response, _send) =
                            start(&client, GET_SHARD_ASSIGNMENTS, &[], &[b""]).await;
                        let response = response.await.unwrap();
                        if !response.headers().contains_key("grpc-status") {
                            break Client::new(response.into_body());
                        }
                    };
                    let last = leading(&(VERSIONS - 1).to_string());
                    while stream.next().await.unwrap() != last {}
                }
            })
        });
        let reads: Vec<_> = reads.collect();
        assert_eq!(answer(response).await, expected(&[], &ok()));
        for read in reads {
            read.await;
        }
    });
}

const GET_SHARD_ASSIGNMENTS: &str = "/io.oxia.proto.v1.OxiaClient/GetShardAssignments";
const PUSH: &str = "/replication.OxiaCoordination/PushShardAssignments";
const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";
const GET_INFO: &str = "/replication.OxiaCoordination/GetInfo";

/// The header with the id of the instance that the tests bind their server to.
const ID: (&str, &str) = ("instance-id", "cluster-a");

/// The features that the server announces, as their encoding lists them.
const FEATURES: [u8; 13] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13];

/// How the error of a write of the `MANIFEST` starts: its cause follows.
const WRITE_FAILED: &str = "failed to write db/MANIFEST: ";

/// The status of an answer to a handshake, as its encoding has it.
const BOUND: u8 = 1;
const ALREADY_BOUND: u8 = 2;
const MISMATCH: u8 = 3;

/// The `n` cores of a server that has its `MANIFEST` on `fs`, whose threads
/// run.
fn serve(runtime: &Runtime, fs: &SimFs, n: usize) -> Vec<Core> {
    let (cores, tasks) = server_on(fs.clone(), n, serving(drop_call));
    spawn_all(runtime, tasks);
    cores
}

/// The two cores of a server that was bound before it started.
async fn serve_bound(runtime: &Runtime) -> Vec<Core> {
    let fs = SimFs::new();
    let mut manifest = Manifest::open(fs.clone(), Path::new("db")).await.unwrap();
    assert!(manifest.set_instance_id("cluster-a").await.unwrap());
    let cores = serve(runtime, &fs, 2);
    for core in &cores {
        let instance_id = &core.state.instance_id;
        instance_id.set("cluster-a".to_owned()).unwrap();
    }
    cores
}

/// The `n` cores of a server, whose threads run, but for the task that serves
/// the coordinator.
fn serve_without_the_coordinator(runtime: &Runtime, n: usize) -> (Vec<Core>, Task) {
    let (cores, mut tasks) = server_on(SimFs::new(), n, serving(drop_call));
    let coordinator = tasks.remove(n);
    spawn_all(runtime, tasks);
    (cores, coordinator)
}

/// Runs the `tasks` of a server as threads that read their inboxes late.
fn spawn_late(runtime: &Runtime, tasks: Vec<Task>) {
    for task in tasks {
        runtime.spawn(now_and_then(runtime.clone(), task)).detach();
    }
}

/// Lets the server do what it can: the time of a simulation moves once every
/// task waits.
async fn settle(runtime: &Runtime) {
    runtime.sleep(Duration::from_secs(1)).await;
}

/// The stream of a coordinator that pushes the assignments, and leaves it
/// open.
struct Push {
    runtime: Runtime,
    send: SendStream<Bytes>,
    response: ResponseFuture,
}

impl Push {
    /// Opens the stream on `core`, which is bound to the instance.
    async fn start(runtime: &Runtime, core: &Core) -> Self {
        let client = connect(runtime, core.internal(Some("cluster-a"))).await;
        let (response, send) = start_open(&client, PUSH, &[ID]).await;
        Push {
            runtime: runtime.clone(),
            send,
            response,
        }
    }

    /// Pushes `assignments`, and lets the server apply them.
    async fn send(&mut self, assignments: &ShardAssignments) {
        let message = assignments.encode_to_vec();
        self.send.send_data(framed(&[&message]), false).unwrap();
        settle(&self.runtime).await;
    }
}

/// The stream of a client that asks for the assignments, and reads them one
/// message at a time.
struct Client {
    body: RecvStream,
    deframer: MessageDeframer,
}

impl Client {
    /// Asks `core` for the assignments of `namespace`.
    async fn start(runtime: &Runtime, core: &Core, namespace: &str) -> Self {
        let client = connect(runtime, core.public(false)).await;
        let request = ShardAssignmentsRequest {
            namespace: namespace.as_bytes().to_vec(),
            ..Default::default()
        };
        let request = request.encode_to_vec();
        let (response, _send) = start(&client, GET_SHARD_ASSIGNMENTS, &[], &[&request]).await;
        Self::of(response).await
    }

    /// The client that gets `response`.
    async fn of(response: ResponseFuture) -> Self {
        Self::new(response.await.unwrap().into_body())
    }

    fn new(body: RecvStream) -> Self {
        Client {
            body,
            deframer: MessageDeframer::new(usize::MAX),
        }
    }

    /// The next assignments, or `None` at the end of the stream.
    async fn next(&mut self) -> Option<ShardAssignments> {
        loop {
            if let Some(message) = self.deframer.take_message().unwrap() {
                return Some(ShardAssignments::decode_from_slice(&message).unwrap());
            }
            let data = self.body.data().await?.unwrap();
            let flow_control = self.body.flow_control();
            flow_control.release_capacity(data.len()).unwrap();
            self.deframer.push(data);
        }
    }
}

/// The answer of the server of `client` to a handshake of the instance `id`.
async fn shake(client: &SendRequest<Bytes>, id: &str) -> Answer {
    let message = handshake_request(id);
    let (response, _send) = start(client, HANDSHAKE, &[], &[&message]).await;
    answer(response).await
}

fn handshake_request(id: &str) -> Vec<u8> {
    HandshakeRequest {
        instance_id: id.as_bytes().to_vec(),
        ..Default::default()
    }
    .encode_to_vec()
}

/// The answer to a handshake with the `status`, as Go encodes it.
fn shaken(status: u8) -> Answer {
    let response = [&[0x08, status, 0x12, 13][..], &FEATURES].concat();
    expected(&[&response], &ok())
}

fn ok() -> Status {
    Status::new(Code::Ok, "")
}

/// The answer to a message `\xff`, which is none of the calls'.
fn not_decoded() -> Answer {
    let error = ShardAssignments::decode_from_slice(b"\xff").unwrap_err();
    expected(&[], &decode_status(error))
}

/// The instance that each of the `cores` is bound to.
fn instance_ids(cores: &[Core]) -> Vec<Option<&str>> {
    let ids = cores.iter().map(|core| core.state.instance_id.get());
    ids.map(|id| id.map(String::as_str)).collect()
}

/// The leader of the shard 1, as each of the `cores` knows it.
fn leaders(cores: &[Core]) -> Vec<String> {
    let leaders = cores.iter().map(|core| core.state.assignments.leader(1));
    leaders
        .map(|leader| String::from_utf8(leader.unwrap()).unwrap())
        .collect()
}

/// The assignments of the namespace `default`, whose only shard, 1, `leader`
/// leads.
fn leading(leader: &str) -> ShardAssignments {
    assignments(&[("default", &[(1, leader)])])
}

/// The assignments of `namespaces`, each with the leaders of its shards.
fn assignments(namespaces: &[(&str, &[(i64, &str)])]) -> ShardAssignments {
    let namespaces = namespaces.iter().map(|&(name, shards)| {
        let assignments = shards.iter().map(|&(shard, leader)| ShardAssignment {
            shard,
            leader: leader.as_bytes().to_vec(),
            ..Default::default()
        });
        let namespace = NamespaceShardsAssignment {
            assignments: assignments.collect(),
            ..Default::default()
        };
        (name.to_owned(), namespace)
    });
    ShardAssignments {
        namespaces: namespaces.collect(),
        ..Default::default()
    }
}

/// The lines that `run` logs from the module, from `level` on: their level,
/// their message and their fields.
fn capture_logs(level: Level, run: impl FnOnce()) -> Vec<String> {
    // As in test_db_process_write_logs_operations_at_debug_level: with a
    // second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(level)
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    let module = " oxia_dataserver::router::no_shard: ";
    logs.text()
        .lines()
        .filter(|line| line.contains(module))
        .map(|line| line.trim_start().replacen(module, " ", 1))
        .collect()
}

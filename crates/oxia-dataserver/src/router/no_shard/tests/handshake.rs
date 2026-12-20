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

use std::iter;
use std::path::Path;

use h2::Reason;
use oxia_common::rpc::grpc::{Code, Status};
use oxia_runtime::{Runtime, Simulation};
use roble::sim::SimFs;
use tracing::Level;

use super::fixtures::{
    ALREADY_BOUND, BOUND, GET_INFO, HANDSHAKE, ID, MISMATCH, capture_logs, handshake_request,
    instance_ids, not_decoded, serve, settle, shake, shaken, spawn_late,
};
use crate::manifest::{Manifest, read_instance_id};
use crate::router::service::tests::{
    Core, answer, connect, drop_call, expected, pause, server_on, serving, simulate, spawn_all,
    start,
};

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

/// How the error of a write of the `MANIFEST` starts: its cause follows.
const WRITE_FAILED: &str = "failed to write db/MANIFEST: ";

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

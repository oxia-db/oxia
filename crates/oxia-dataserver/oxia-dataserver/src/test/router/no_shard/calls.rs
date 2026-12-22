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

use std::cell::OnceCell;
use std::path::Path;
use std::rc::Rc;

use buffa::Message;
use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use roble::sim::SimFs;
use tokio::sync::oneshot;
use tracing::Level;

use super::fixtures::{
    ALREADY_BOUND, BOUND, Client, FEATURES, GET_INFO, GET_SHARD_ASSIGNMENTS, ID, PUSH, Push,
    assignments, capture_logs, leading, not_decoded, ok, serve, serve_without_the_coordinator,
    settle, shake, shaken,
};
use crate::manifest::Manifest;
use crate::router::inbox::{ToCore, inbox};
use crate::router::no_shard::{CoordinatorRequest, serve_coordinator};
use crate::router::service::tests::{
    answer, connect, drop_call, expected, on_two_threads, serving, simulate, start,
};

/// The bytes are those of Go's server.
#[test]
fn test_internal_get_info_accepts_matching_instance_id() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let client = connect(&runtime, cores[0].control(Some("cluster-a"))).await;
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
        let client = connect(&runtime, cores[0].control(None)).await;
        assert_eq!(shake(&client, "cluster-a").await, gone);
        let mut push = Push::start(&runtime, &cores[0]).await;
        push.send(&leading("server1")).await;
        assert_eq!(answer(push.response).await, gone);
    });
}

/// The answer of a handshake waits for the last core to have the id, which the
/// control thread has before any core. A core
/// that has stopped gets no more calls, and isn't waited for.
#[test]
fn test_serve_coordinator_binds_the_cores_in_turn() {
    simulate(|runtime| async move {
        let ((first, mut to_first), (last, mut to_last)) = (inbox(), inbox());
        let (stopped, _) = inbox();
        let (coordinator, requests) = inbox();
        let manifest = Manifest::open(SimFs::new(), Path::new("db")).await;
        let cores = vec![first, stopped, last];
        let copy = Rc::new(OnceCell::new());
        let serving = serve_coordinator(requests, manifest.unwrap(), cores, Rc::clone(&copy));
        runtime.spawn(serving).detach();
        let (answer, mut answered) = oneshot::channel();
        coordinator.send(CoordinatorRequest::Bind {
            instance_id: "cluster-a".to_owned(),
            answer,
        });
        for to_core in [&mut to_first, &mut to_last] {
            settle(&runtime).await;
            assert!(answered.try_recv().is_err());
            // The control thread's copy, which its router checks, comes first
            assert_eq!(copy.get().map(String::as_str), Some("cluster-a"));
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
                let client = connect(&runtime, cores[0].control(None)).await;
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
        let client = connect(&runtime, core.control(None)).await;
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
                    // The assignments may not have arrived yet, which ends
                    // the call: ask again
                    let last = leading(&(VERSIONS - 1).to_string());
                    'calls: loop {
                        let (response, _send) =
                            start(&client, GET_SHARD_ASSIGNMENTS, &[], &[b""]).await;
                        let mut stream = Client::of(response);
                        while let Some(assignments) = stream.next().await {
                            if assignments == last {
                                break 'calls;
                            }
                        }
                    }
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

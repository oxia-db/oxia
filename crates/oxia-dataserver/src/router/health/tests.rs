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

//! The tests make their calls through h2 and the routers. The public one
//! checks the authority of the calls, and no assignment allows the one that
//! the tests name.

use std::collections::BTreeMap;
use std::future::{pending, poll_fn};
use std::iter;
use std::pin::Pin;
use std::time::Duration;

use bytes::Bytes;
use h2::client::{ResponseFuture, SendRequest};
use oxia_common::rpc::grpc_server::serve_connection;
use roble::sim::SimFs;
use tokio::io::duplex;
use tokio::sync::oneshot;

use super::ServingStatus::{NOT_SERVING, SERVICE_UNKNOWN, SERVING};
use super::*;
use crate::router::no_shard::tests::{ID, Push, leading, ok, serve, settle};
use crate::router::service::tests::{Answer, answer, connect, expected, simulate, start};

#[test]
fn test_internal_health_check_remains_open_while_uninitialized() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let client = connect(&runtime, cores[0].internal(None)).await;
        assert_eq!(check(&client, "").await, statuses(&[SERVING]));
    });
}

/// The coordinator pushes the assignments on a core, and the probes come to
/// every one, on both ports.
#[test]
fn test_shard_assignment_dispatcher_readiness_probe() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 2);
        let mut push = Push::start(&runtime, &cores[0]).await;
        let mut clients = Vec::new();
        for core in &cores {
            clients.push(connect(&runtime, core.public(true)).await);
            clients.push(connect(&runtime, core.internal(None)).await);
        }
        for client in &clients {
            // Readiness probe should fail while not initialized
            assert_eq!(check(client, READINESS).await, unknown());
        }
        push.send(&leading("server1")).await;
        for client in &clients {
            assert_eq!(check(client, READINESS).await, statuses(&[SERVING]));
        }
    });
}

/// A standalone server is ready from the start.
#[test]
fn test_public_health_check() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let client = connect(&runtime, cores[0].standalone()).await;
        assert_eq!(check(&client, READINESS).await, statuses(&[SERVING]));
    });
}

/// The bytes are those of Go's client and server.
#[test]
fn test_check() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let mut push = Push::start(&runtime, &cores[0]).await;
        push.send(&leading("server1")).await;
        let client = connect(&runtime, cores[0].public(true)).await;
        let serving = || expected(&[b"\x08\x01"], &ok());
        for (message, answered) in [
            (&b""[..], serving()),
            (b"\x0a\x0eoxia-readiness", serving()),
            (b"\x0a\x05other", unknown()),
        ] {
            let (response, _send) = start(&client, CHECK, &[], &[message]).await;
            assert_eq!(answer(response).await, answered);
        }
    });
}

/// The name of a service is UTF-8, as in Go.
#[test]
fn test_serve_refuses_a_message_that_does_not_decode() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let client = connect(&runtime, cores[0].public(true)).await;
        let name = b"\x0a\x01\xff";
        for (method, message) in [
            (CHECK, &b"\xff"[..]),
            (CHECK, name),
            (LIST, b"\xff"),
            (WATCH, b"\xff"),
            (WATCH, name),
        ] {
            let error = HealthCheckRequest::decode_from_slice(message).unwrap_err();
            let (response, _send) = start(&client, method, &[], &[message]).await;
            assert_eq!(
                answer(response).await,
                expected(&[], &decode_status(error)),
                "{method}: {message:?}"
            );
        }
    });
}

#[test]
fn test_list() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let mut push = Push::start(&runtime, &cores[0]).await;
        // The internal port has its instance checked for this one
        let client = connect(&runtime, cores[0].internal(None)).await;
        let list = async || {
            let (response, _send) = start(&client, LIST, &[ID], &[b""]).await;
            let (messages, status) = answer(response).await;
            assert_eq!((messages.len(), status), (1, expected(&[], &ok()).1));
            let response = HealthListResponse::decode_from_slice(&messages[0]).unwrap();
            let statuses = response.statuses.into_iter();
            statuses
                .map(|(service, response)| (service, response.status.as_known().unwrap()))
                .collect::<BTreeMap<_, _>>()
        };
        let named = |statuses: &[(&str, ServingStatus)]| {
            let statuses = statuses.iter();
            statuses
                .map(|(service, status)| ((*service).to_owned(), *status))
                .collect::<BTreeMap<_, _>>()
        };
        assert_eq!(list().await, named(&[("", SERVING)]));
        push.send(&leading("server1")).await;
        let ready = named(&[("", SERVING), (READINESS, SERVING)]);
        assert_eq!(list().await, ready);
        cores[0].state.assignments.close();
        let closed = named(&[("", NOT_SERVING), (READINESS, NOT_SERVING)]);
        assert_eq!(list().await, closed);
    });
}

/// A watch gets the status of its service, then each change, until the close
/// of the server ends it.
#[test]
fn test_watch_sends_each_change() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 2);
        let mut push = Push::start(&runtime, &cores[0]).await;
        let client = connect(&runtime, cores[1].public(true)).await;
        let watches = [
            watch(&client, "").await,
            watch(&client, READINESS).await,
            watch(&client, "other").await,
        ];
        settle(&runtime).await;
        // The second changes no status
        for leader in ["server1", "server2"] {
            push.send(&leading(leader)).await;
        }
        cores[1].state.assignments.close();
        for (watch, sent) in iter::zip(
            watches,
            [
                &[SERVING, NOT_SERVING][..],
                &[SERVICE_UNKNOWN, SERVING, NOT_SERVING],
                &[SERVICE_UNKNOWN],
            ],
        ) {
            assert_eq!(answer(watch).await, statuses(sent));
        }
    });
}

/// Once the server closes, nothing serves, and a watch ends with its first
/// status. A readiness still unknown then stays so, until the first assignments
/// come, if they still do.
#[test]
fn test_serve_after_the_close() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 2);
        cores[1].state.assignments.close();
        let client = connect(&runtime, cores[1].public(true)).await;
        let answers = async |service| {
            let checked = check(&client, service).await;
            (checked, answer(watch(&client, service).await).await)
        };
        let not_serving = || (statuses(&[NOT_SERVING]), statuses(&[NOT_SERVING]));
        assert_eq!(answers("").await, not_serving());
        let not_known = (unknown(), statuses(&[SERVICE_UNKNOWN]));
        assert_eq!(answers(READINESS).await, not_known);

        // The other core hasn't closed yet, and takes them
        let mut push = Push::start(&runtime, &cores[0]).await;
        push.send(&leading("server1")).await;
        for service in ["", READINESS] {
            assert_eq!(answers(service).await, not_serving(), "{service:?}");
        }
    });
}

/// A client that doesn't read gets, once it does, the status that waited to
/// go, then the latest one, and not the one in between. Its watch ends only
/// then, though the server has closed meanwhile.
#[test]
fn test_watch_busy_client_gets_latest_status() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 1);
        let (client_io, server_io) = duplex(1 << 20);
        let service = cores[0].public(true);
        let served = serve_connection(runtime.clone(), server_io, service, pending());
        runtime.spawn(served).detach();
        let mut client = h2::client::Builder::new();
        let client = client.initial_window_size(0).handshake(client_io).await;
        let (client, mut connection) = client.unwrap();
        let (open, mut opened) = oneshot::channel();
        runtime
            .spawn(async move {
                let opened = poll_fn(|cx| {
                    assert!(Pin::new(&mut connection).poll(cx).is_pending());
                    Pin::new(&mut opened).poll(cx)
                });
                opened.await.unwrap();
                connection.set_initial_window_size(1 << 16).unwrap();
                let _ = connection.await;
            })
            .detach();

        let mut answered = runtime.spawn(answer(watch(&client, READINESS).await));
        settle(&runtime).await;
        let mut push = Push::start(&runtime, &cores[0]).await;
        push.send(&leading("server1")).await;
        cores[0].state.assignments.close();
        let waited = runtime.timeout(Duration::from_secs(60), &mut answered);
        assert!(waited.await.is_err());

        open.send(()).unwrap();
        let sent = statuses(&[SERVICE_UNKNOWN, NOT_SERVING]);
        assert_eq!(answered.await, sent);
    });
}

const CHECK: &str = "/grpc.health.v1.Health/Check";
const LIST: &str = "/grpc.health.v1.Health/List";
const WATCH: &str = "/grpc.health.v1.Health/Watch";

/// The answer of the server of `client` to a check of `service`.
async fn check(client: &SendRequest<Bytes>, service: &str) -> Answer {
    let (response, _send) = start(client, CHECK, &[], &[&request(service)]).await;
    answer(response).await
}

/// Starts a watch of `service`.
async fn watch(client: &SendRequest<Bytes>, service: &str) -> ResponseFuture {
    let (response, _send) = start(client, WATCH, &[], &[&request(service)]).await;
    response
}

fn request(service: &str) -> Vec<u8> {
    HealthCheckRequest {
        service: service.to_owned(),
        ..Default::default()
    }
    .encode_to_vec()
}

/// The answer that sends each of `statuses`.
fn statuses(statuses: &[ServingStatus]) -> Answer {
    let messages = statuses.iter().map(|&status| response(status));
    let messages: Vec<_> = messages.map(|message| message.encode_to_vec()).collect();
    let messages: Vec<_> = messages.iter().map(Vec::as_slice).collect();
    expected(&messages, &ok())
}

/// The answer to a check of a service that the server doesn't know.
fn unknown() -> Answer {
    expected(&[], &Status::new(Code::NotFound, "unknown service"))
}

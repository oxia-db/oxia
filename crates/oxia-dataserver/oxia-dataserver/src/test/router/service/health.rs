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

use std::collections::BTreeMap;
use std::iter;
use std::time::Duration;

use buffa::Message;
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse, HealthListResponse};

use oxia_error::{Code, Status};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus::{
    NOT_SERVING, SERVICE_UNKNOWN, SERVING,
};
use oxia_rt::Runtime;

use oxia_dscp::health::READINESS;
use oxia_stream::method::decode_status;

use super::fixtures::{Push, leading};
use crate::slots::tests::fixtures::{
    Answer, Client, ID, Response, TestServer, accept, answer, expected, ok, run, start,
};

#[test]
fn test_internal_health_check_remains_open_while_uninitialized() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 1, Some("cluster-a"), accept).await;
        let client = server.internal();
        assert_eq!(check(&client, "").await, statuses(&[SERVING]));
    });
}

/// The probes come to every slot, on both ports.
#[test]
fn test_shard_assignment_dispatcher_readiness_probe() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 2, Some("cluster-a"), accept).await;
        let mut push = Push::start(&runtime, &server).await;
        // On connections that reach every slot, but for bad luck
        let clients = (0..8).flat_map(|_| [server.public(), server.internal()]);
        let clients: Vec<_> = clients.collect();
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

/// The bytes are those of Go's client and server.
#[test]
fn test_check() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 1, Some("cluster-a"), accept).await;
        let mut push = Push::start(&runtime, &server).await;
        push.send(&leading("server1")).await;
        let client = server.public();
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
    run(|runtime| async move {
        let server = TestServer::start(&runtime, 1, Some("cluster-a"), accept).await;
        let client = server.public();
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
    run(|runtime| async move {
        let (mut server, release) = TestServer::holding(&runtime, 1, false).await;
        let mut push = Push::start(&runtime, &server).await;
        // The internal port has its instance checked for this one
        let client = server.internal();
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
        drop(push);
        let closing = server.closing();
        until_not_serving(&runtime, &client).await;
        let closed = named(&[("", NOT_SERVING), (READINESS, NOT_SERVING)]);
        assert_eq!(list().await, closed);
        release.add_permits(1);
        closing.await.unwrap();
    });
}

/// A watch gets the status of its service, then each change, until the close
/// of the server ends it.
#[test]
fn test_watch_sends_each_change() {
    run(|runtime| async move {
        let mut server = TestServer::start(&runtime, 2, Some("cluster-a"), accept).await;
        let mut push = Push::start(&runtime, &server).await;
        let client = server.public();
        let watches = [
            watch(&client, "").await,
            watch(&client, READINESS).await,
            watch(&client, "other").await,
        ];
        wait(&runtime).await;
        // The second changes no status
        for leader in ["server1", "server2"] {
            push.send(&leading(leader)).await;
        }
        // The last status that a watch hasn't sent yet is the one it sends
        wait(&runtime).await;
        drop(push);
        let closing = server.closing();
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
        closing.await.unwrap();
    });
}

/// Once the server closes, nothing serves, and a watch ends with its first
/// status. A readiness still unknown then stays so.
#[test]
fn test_serve_after_the_close() {
    run(|runtime| async move {
        let (mut server, release) = TestServer::holding(&runtime, 1, true).await;
        let closing = server.closing();
        let client = server.public();
        until_not_serving(&runtime, &client).await;
        let answers = async |service| {
            let checked = check(&client, service).await;
            (checked, answer(watch(&client, service).await).await)
        };
        let not_serving = (statuses(&[NOT_SERVING]), statuses(&[NOT_SERVING]));
        assert_eq!(answers("").await, not_serving);
        let not_known = (unknown(), statuses(&[SERVICE_UNKNOWN]));
        assert_eq!(answers(READINESS).await, not_known);
        release.add_permits(1);
        closing.await.unwrap();
    });
}

/// A client that doesn't read gets, once it does, the status that waited to
/// go, then the latest one, and not the one in between. Its watch ends only
/// then, though the server has closed meanwhile. The client takes the first
/// status, of 5 bytes, and no more until it reads.
#[test]
fn test_watch_busy_client_gets_latest_status() {
    run(|runtime| async move {
        let (mut server, release) = TestServer::holding(&runtime, 1, false).await;
        let client = server.public();
        let client = client.with_window(5);
        let watching = watch(&client, READINESS).await;
        wait(&runtime).await;
        let mut push = Push::start(&runtime, &server).await;
        push.send(&leading("server1")).await;
        wait(&runtime).await;
        drop(push);
        let closing = server.closing();
        until_not_serving(&runtime, &server.public()).await;
        wait(&runtime).await;

        let sent = statuses(&[SERVICE_UNKNOWN, SERVING, NOT_SERVING]);
        assert_eq!(answer(watching).await, sent);
        release.add_permits(1);
        closing.await.unwrap();
    });
}

const CHECK: &str = "/grpc.health.v1.Health/Check";
const LIST: &str = "/grpc.health.v1.Health/List";
const WATCH: &str = "/grpc.health.v1.Health/Watch";

/// The answer of the server of `client` to a check of `service`.
async fn check(client: &Client, service: &str) -> Answer {
    let (response, _send) = start(client, CHECK, &[], &[&request(service)]).await;
    answer(response).await
}

/// Starts a watch of `service`.
async fn watch(client: &Client, service: &str) -> Response {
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
    let messages = statuses.iter().map(|&status| HealthCheckResponse {
        status: status.into(),
        ..Default::default()
    });
    let messages: Vec<_> = messages.map(|message| message.encode_to_vec()).collect();
    let messages: Vec<_> = messages.iter().map(Vec::as_slice).collect();
    expected(&messages, &ok())
}

/// The answer to a check of a service that the server doesn't know.
fn unknown() -> Answer {
    expected(&[], &Status::new(Code::NotFound, "unknown service"))
}

/// Lets the slots do what they have to.
async fn wait(runtime: &Runtime) {
    runtime.sleep(Duration::from_millis(200)).await;
}

/// Waits until the server of `client` closes.
async fn until_not_serving(runtime: &Runtime, client: &Client) {
    while check(client, "").await != statuses(&[NOT_SERVING]) {
        runtime.sleep(Duration::from_millis(5)).await;
    }
}

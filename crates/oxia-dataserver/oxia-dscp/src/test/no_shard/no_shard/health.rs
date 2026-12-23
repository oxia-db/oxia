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

use buffa::Message;
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse, HealthListResponse};

use oxia_error::{Code, Status};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus::{
    NOT_SERVING, SERVICE_UNKNOWN, SERVING,
};

use oxia_rpc::test_client::{Answer, Client, Response, answer, expected, start};
use oxia_stream::method::decode_status;

use super::fixtures::{Served, leading, ok, run};
use crate::health::READINESS;

#[test]
fn test_shard_assignment_dispatcher_readiness_probe() {
    run(|runtime| async move {
        let served = Served::start(&runtime).await;
        let clients = [served.client(), served.client()];
        for client in &clients {
            // Readiness probe should fail while not initialized
            assert_eq!(check(client, READINESS).await, unknown());
        }
        served.push(&leading("server1")).await;
        for client in &clients {
            assert_eq!(check(client, READINESS).await, statuses(&[SERVING]));
        }
    });
}

/// The bytes are those of Go's client and server.
#[test]
fn test_check() {
    run(|runtime| async move {
        let served = Served::start(&runtime).await;
        served.push(&leading("server1")).await;
        let client = served.client();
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
        let served = Served::start(&runtime).await;
        let client = served.client();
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
        let served = Served::start(&runtime).await;
        let client = served.client();
        let list = async || {
            let (response, _send) = start(&client, LIST, &[], &[b""]).await;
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
        served.push(&leading("server1")).await;
        let ready = named(&[("", SERVING), (READINESS, SERVING)]);
        assert_eq!(list().await, ready);
        served.assignments.close();
        let closed = named(&[("", NOT_SERVING), (READINESS, NOT_SERVING)]);
        assert_eq!(list().await, closed);
    });
}

/// A watch gets the status of its service, then each change, until the close
/// of the server ends it.
#[test]
fn test_watch_sends_each_change() {
    run(|runtime| async move {
        let served = Served::start(&runtime).await;
        let client = served.client();
        let watches = [
            watch(&client, "").await,
            watch(&client, READINESS).await,
            watch(&client, "other").await,
        ];
        served.settle().await;
        // The second changes no status
        for leader in ["server1", "server2"] {
            served.push(&leading(leader)).await;
        }
        served.assignments.close();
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
    run(|runtime| async move {
        let served = Served::start(&runtime).await;
        served.assignments.close();
        let client = served.client();
        let answers = async |service| {
            let checked = check(&client, service).await;
            (checked, answer(watch(&client, service).await).await)
        };
        let not_serving = || (statuses(&[NOT_SERVING]), statuses(&[NOT_SERVING]));
        assert_eq!(answers("").await, not_serving());
        let not_known = (unknown(), statuses(&[SERVICE_UNKNOWN]));
        assert_eq!(answers(READINESS).await, not_known);

        // Those that come late
        served.push(&leading("server1")).await;
        for service in ["", READINESS] {
            assert_eq!(answers(service).await, not_serving(), "{service:?}");
        }
    });
}

/// A client that doesn't read gets, once it does, the status that waited to
/// go, then the latest one, and not the one in between. Its watch ends only
/// then, though the server has closed meanwhile. The client takes the first
/// status, of 5 bytes, and no more until it reads.
#[test]
fn test_watch_busy_client_gets_latest_status() {
    run(|runtime| async move {
        let served = Served::start(&runtime).await;
        let client = served.client();
        let client = client.with_window(5);
        let watching = watch(&client, READINESS).await;
        served.settle().await;
        served.push(&leading("server1")).await;
        served.assignments.close();
        served.settle().await;

        let sent = statuses(&[SERVICE_UNKNOWN, SERVING, NOT_SERVING]);
        assert_eq!(answer(watching).await, sent);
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

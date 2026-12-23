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
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use buffa::Message;
use bytes::Bytes;
use futures_core::Stream;
use grpc_compio::{Code, Request, Response, Status};
use oxia_db::tests::poll_now;
use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_dsapi::stream::ReplyStream;
use oxia_dsdp::handler::public::decode_error;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus::{
    NOT_SERVING, SERVICE_UNKNOWN, SERVING,
};
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse, HealthListResponse};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_proto::services::health::health_server::Health;

use super::{HealthService, READINESS};

#[test]
fn test_shard_assignment_dispatcher_readiness_probe() {
    let (dispatcher, health) = start();
    // Readiness probe should fail while not initialized
    assert_unknown(check(&health, READINESS));
    assign(&dispatcher);
    assert_eq!(check(&health, READINESS).unwrap(), SERVING);
}

/// The bytes are those of Go's client and server.
#[test]
fn test_check() {
    let (dispatcher, health) = start();
    assign(&dispatcher);
    for message in [&b""[..], b"\x0a\x0eoxia-readiness"] {
        let response = answer(health.check(request(message))).unwrap();
        assert_eq!(response, b"\x08\x01"[..]);
    }
    let response = answer(health.check(request(b"\x0a\x05other")));
    assert_unknown(response);
}

/// The name of a service is UTF-8, as in Go.
#[test]
fn test_serve_refuses_a_message_that_does_not_decode() {
    let (_, health) = start();
    let garbled = b"\xff";
    let name = b"\x0a\x01\xff";
    let error = |message| {
        let error = HealthCheckRequest::decode_from_slice(message).unwrap_err();
        format!("{:?}", decode_error(error))
    };
    for message in [&garbled[..], name] {
        let checked = answer(health.check(request(message))).unwrap_err();
        assert_eq!(format!("{checked:?}"), error(message));
        let watched = answer(health.watch(request(message))).unwrap_err();
        assert_eq!(format!("{watched:?}"), error(message));
    }
    let listed = answer(health.list(request(garbled))).unwrap_err();
    assert_eq!(format!("{listed:?}"), error(garbled));
}

#[test]
fn test_list() {
    let (dispatcher, health) = start();
    let list = || {
        let response = answer(health.list(request(b""))).unwrap();
        let response = HealthListResponse::decode_from_slice(&response).unwrap();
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
    assert_eq!(list(), named(&[("", SERVING)]));
    assign(&dispatcher);
    assert_eq!(list(), named(&[("", SERVING), (READINESS, SERVING)]));
    dispatcher.close();
    let closed = named(&[("", NOT_SERVING), (READINESS, NOT_SERVING)]);
    assert_eq!(list(), closed);
}

/// A watch gets the status of its service, then each change, until the close
/// of the server ends it.
#[test]
fn test_watch_sends_each_change() {
    let (dispatcher, health) = start();
    let mut watches = ["", READINESS, "other"].map(|service| watch(&health, service));
    let mut next = || watches.each_mut().map(next);
    let sent = |status| Poll::Ready(Some(status));
    assert_eq!(
        next(),
        [SERVING, SERVICE_UNKNOWN, SERVICE_UNKNOWN].map(sent)
    );
    assert_eq!(next(), [Poll::Pending; 3]);
    assign(&dispatcher);
    assert_eq!(next(), [Poll::Pending, sent(SERVING), Poll::Pending]);
    // The second changes no status
    assign(&dispatcher);
    assert_eq!(next(), [Poll::Pending; 3]);
    dispatcher.close();
    let closed = [sent(NOT_SERVING), sent(NOT_SERVING), Poll::Ready(None)];
    assert_eq!(next(), closed);
    assert_eq!(next(), [Poll::Ready(None); 3]);
}

/// Once the server closes, nothing serves, and a watch ends with its first
/// status. A readiness still unknown then stays so, until the first assignments
/// come, if they still do.
#[test]
fn test_serve_after_the_close() {
    let (dispatcher, health) = start();
    dispatcher.close();
    let watched = |service| {
        let mut watch = watch(&health, service);
        let status = next(&mut watch);
        assert_eq!(next(&mut watch), Poll::Ready(None), "{service:?}");
        status
    };
    assert_eq!(check(&health, "").unwrap(), NOT_SERVING);
    assert_eq!(watched(""), Poll::Ready(Some(NOT_SERVING)));
    assert_unknown(check(&health, READINESS));
    assert_eq!(watched(READINESS), Poll::Ready(Some(SERVICE_UNKNOWN)));

    // Those that come late
    assign(&dispatcher);
    for service in ["", READINESS] {
        assert_eq!(check(&health, service).unwrap(), NOT_SERVING, "{service:?}");
        assert_eq!(watched(service), Poll::Ready(Some(NOT_SERVING)));
    }
}

/// A client that doesn't read gets, once it does, the latest status, and not the
/// one in between. Its watch ends only then, though the server has closed
/// meanwhile.
#[test]
fn test_watch_busy_client_gets_latest_status() {
    let (dispatcher, health) = start();
    let mut watch = watch(&health, READINESS);
    assert_eq!(next(&mut watch), Poll::Ready(Some(SERVICE_UNKNOWN)));
    assign(&dispatcher);
    dispatcher.close();
    assert_eq!(next(&mut watch), Poll::Ready(Some(NOT_SERVING)));
    assert_eq!(next(&mut watch), Poll::Ready(None));
}

/// The health of a server with no assignments yet.
fn start() -> (Rc<ShardAssignmentsDispatcher>, HealthService) {
    let dispatcher = Rc::new(ShardAssignmentsDispatcher::new());
    let health = HealthService::new(Rc::clone(&dispatcher));
    (dispatcher, health)
}

/// Gives the server a new version of the assignments.
fn assign(dispatcher: &ShardAssignmentsDispatcher) {
    dispatcher.update(Rc::new(ShardAssignments::default().into()));
}

fn request(message: &[u8]) -> Request<Bytes> {
    Request::new(Bytes::copy_from_slice(message))
}

fn request_for(service: &str) -> Request<Bytes> {
    let request = HealthCheckRequest {
        service: service.to_owned(),
        ..Default::default()
    };
    Request::new(request.encode_to_bytes())
}

/// The answer to `call`, which waits for nothing.
fn answer<T>(call: impl Future<Output = Result<Response<T>, Status>>) -> Result<T, Status> {
    let Poll::Ready(answer) = poll_now(call) else {
        panic!("the call waits")
    };
    answer.map(Response::into_inner)
}

fn check(health: &HealthService, service: &str) -> Result<ServingStatus, Status> {
    answer(health.check(request_for(service))).map(|response| read_status(&response))
}

fn watch(health: &HealthService, service: &str) -> ReplyStream {
    answer(health.watch(request_for(service))).unwrap()
}

/// What `watch` sends now, if anything.
fn next(watch: &mut ReplyStream) -> Poll<Option<ServingStatus>> {
    let next = Pin::new(watch).poll_next(&mut Context::from_waker(Waker::noop()));
    next.map(|next| next.map(|response| read_status(&response.unwrap())))
}

fn read_status(response: &[u8]) -> ServingStatus {
    let response = HealthCheckResponse::decode_from_slice(response).unwrap();
    response.status.as_known().unwrap()
}

/// Checks that the server doesn't know the service that `answer` is for.
fn assert_unknown<T: std::fmt::Debug>(answer: Result<T, Status>) {
    let status = answer.unwrap_err();
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(status.message(), "unknown service");
}

#[test]
fn test_health_service_debug() {
    let health = HealthService::new(Rc::default());
    assert_eq!(format!("{health:?}"), "HealthService { .. }");
}

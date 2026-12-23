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

use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue};
use oxia_rt::Runtime;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;
use crate::connection::Connection;
use crate::connection::tests::{run, until};
use crate::test_server::TestServer;
use grpc_compio::server::{Call, Service};
use oxia_auth::{AuthError, Authenticated, AuthenticationProvider};
use oxia_error::Status;
use oxia_metrics::gather;

const TEST_SERVICE: &str = "grpc.testing.TestService";
const EMPTY_CALL: &str = "/grpc.testing.TestService/EmptyCall";
const UNARY_CALL: &str = "/grpc.testing.TestService/UnaryCall";
const STREAMING_OUTPUT_CALL: &str = "/grpc.testing.TestService/StreamingOutputCall";
const FULL_DUPLEX_CALL: &str = "/grpc.testing.TestService/FullDuplexCall";
const HALF_DUPLEX_CALL: &str = "/grpc.testing.TestService/HalfDuplexCall";
const EXPIRED_CALL: &str = "/grpc.testing.TestService/ExpiredCall";
const CANCELED_CALL: &str = "/grpc.testing.TestService/CanceledCall";
const UNOPENED_CALL: &str = "/grpc.testing.TestService/UnopenedCall";

#[test]
fn test_unary() {
    run(|runtime| async move {
        let (_server, connection) = serve(&runtime).await;

        let response = connection.invoke(EMPTY_CALL, Bytes::new(), HeaderMap::new(), None);
        response.await.unwrap();
        let expected = Expected::new(1, 1, 1, Code::Ok);
        assert_metrics("server", CallType::Unary, "EmptyCall", expected);
        assert_metrics("client", CallType::Unary, "EmptyCall", expected);

        let response = connection.invoke(UNARY_CALL, Bytes::new(), HeaderMap::new(), None);
        assert_eq!(response.await.unwrap_err().code(), Code::InvalidArgument);
        let server = Expected::new(1, 1, 0, Code::InvalidArgument);
        assert_metrics("server", CallType::Unary, "UnaryCall", server);
        let client = Expected::new(1, 0, 1, Code::InvalidArgument);
        assert_metrics("client", CallType::Unary, "UnaryCall", client);
    });
}

#[test]
fn test_server_stream() {
    run(|runtime| async move {
        let (_server, connection) = serve(&runtime).await;

        let stream = connection
            .new_stream(
                STREAMING_OUTPUT_CALL,
                CallType::ServerStreaming,
                HeaderMap::new(),
                None,
            )
            .await
            .unwrap();
        stream.send_msg(Bytes::new()).await.unwrap();
        stream.close_send();
        for _ in 0..3 {
            stream.recv_msg().await.unwrap().unwrap();
        }
        assert_eq!(stream.recv_msg().await.unwrap(), None);

        let server = Expected::new(1, 1, 3, Code::Ok);
        assert_metrics(
            "server",
            CallType::ServerStreaming,
            "StreamingOutputCall",
            server,
        );
        let client = Expected::new(1, 3, 1, Code::Ok);
        assert_metrics(
            "client",
            CallType::ServerStreaming,
            "StreamingOutputCall",
            client,
        );
    });
}

#[test]
fn test_bidi_stream() {
    run(|runtime| async move {
        let (_server, connection) = serve(&runtime).await;

        let stream = connection
            .new_stream(
                FULL_DUPLEX_CALL,
                CallType::BidiStreaming,
                HeaderMap::new(),
                None,
            )
            .await
            .unwrap();
        for _ in 0..2 {
            stream.send_msg(Bytes::new()).await.unwrap();
            stream.recv_msg().await.unwrap().unwrap();
        }
        stream.close_send();
        assert_eq!(stream.recv_msg().await.unwrap(), None);

        let expected = Expected::new(1, 2, 2, Code::Ok);
        assert_metrics(
            "server",
            CallType::BidiStreaming,
            "FullDuplexCall",
            expected,
        );
        assert_metrics(
            "client",
            CallType::BidiStreaming,
            "FullDuplexCall",
            expected,
        );
    });
}

#[test]
fn test_unauthenticated() {
    run(|runtime| async move {
        let provider: Rc<dyn AuthenticationProvider> = Rc::new(RejectingProvider);
        let service = Rc::new(TestService);
        let server = TestServer::start_with(&runtime, "127.0.0.1:0", service, None, Some(provider));
        let server = server.await;
        let target = format!("127.0.0.1:{}", server.port());
        let connection = Connection::new(&runtime, &target, None, None, Rc::new(|_| {})).unwrap();

        let stream = connection
            .new_stream(
                HALF_DUPLEX_CALL,
                CallType::BidiStreaming,
                HeaderMap::new(),
                None,
            )
            .await
            .unwrap();
        let status = stream.recv_msg().await.unwrap_err();
        assert_eq!(status.code(), Code::Unauthenticated);

        let expected = Expected::new(1, 0, 0, Code::Unauthenticated);
        assert_metrics(
            "server",
            CallType::BidiStreaming,
            "HalfDuplexCall",
            expected,
        );
        assert_metrics(
            "client",
            CallType::BidiStreaming,
            "HalfDuplexCall",
            expected,
        );
    });
}

#[test]
fn test_stream_that_doesnt_open() {
    run(|runtime| async move {
        let connection = Connection::new(&runtime, "127.0.0.1:1", None, None, Rc::new(|_| {}));
        let connection = connection.unwrap();
        let timeout = Some(Duration::ZERO);
        let opened = connection.new_stream(
            UNOPENED_CALL,
            CallType::BidiStreaming,
            HeaderMap::new(),
            timeout,
        );
        assert_eq!(opened.await.unwrap_err().code(), Code::DeadlineExceeded);

        let expected = Expected::new(1, 0, 0, Code::DeadlineExceeded);
        assert_metrics("client", CallType::BidiStreaming, "UnopenedCall", expected);
    });
}

#[test]
fn test_stream_that_expires() {
    run(|runtime| async move {
        let (_server, connection) = serve(&runtime).await;

        let mut metadata = HeaderMap::new();
        // Long enough that the stream opens before it ends on a loaded machine
        metadata.insert("grpc-timeout", HeaderValue::from_static("2S"));
        let stream = connection.new_stream(EXPIRED_CALL, CallType::BidiStreaming, metadata, None);
        let stream = stream.await.unwrap();
        // The `grpc-timeout` is the client's deadline too, in grpc-compio
        let status = stream.recv_msg().await.unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded);
        // The server ends the call at the same deadline, or on the client's
        // reset, whichever comes first
        let server_ended = || {
            handled("server", "ExpiredCall", Code::DeadlineExceeded)
                || handled("server", "ExpiredCall", Code::Cancelled)
        };
        for _ in 0..500 {
            if server_ended() {
                break;
            }
            runtime.sleep(Duration::from_millis(10)).await;
        }
        assert!(server_ended(), "{}", gather());

        let client = Expected::new(1, 0, 0, Code::DeadlineExceeded);
        assert_metrics("client", CallType::BidiStreaming, "ExpiredCall", client);
    });
}

#[test]
fn test_stream_that_the_client_cancels() {
    run(|runtime| async move {
        let (_server, connection) = serve(&runtime).await;

        let stream = connection.new_stream(
            CANCELED_CALL,
            CallType::BidiStreaming,
            HeaderMap::new(),
            None,
        );
        let stream = stream.await.unwrap();
        stream.send_msg(Bytes::new()).await.unwrap();
        stream.recv_msg().await.unwrap().unwrap();
        drop(stream);
        until(&runtime, || {
            handled("server", "CanceledCall", Code::Cancelled)
        })
        .await;

        let expected = Expected::new(1, 1, 1, Code::Cancelled);
        assert_metrics("server", CallType::BidiStreaming, "CanceledCall", expected);
    });
}

#[test]
fn test_register_pre_initializes_series() {
    let service = "grpc.testing.RegisteredService";
    let methods = [
        (CallType::Unary, "/grpc.testing.RegisteredService/EmptyCall"),
        (
            CallType::ClientStreaming,
            "/grpc.testing.RegisteredService/StreamingInputCall",
        ),
        (
            CallType::ServerStreaming,
            "/grpc.testing.RegisteredService/StreamingOutputCall",
        ),
        (
            CallType::BidiStreaming,
            "/grpc.testing.RegisteredService/FullDuplexCall",
        ),
    ];

    register(methods);

    let text = gather();
    let of_service = |name: &str| -> Vec<&str> {
        let service = format!("grpc_service=\"{service}\"");
        text.lines()
            .filter(|line| line.starts_with(&format!("{name}{{")) && line.contains(&service))
            .collect()
    };
    for (name, help) in [
        ("grpc_server_started_total", SERVER_NAMES.started_help),
        ("grpc_server_msg_sent_total", SERVER_NAMES.sent_help),
        ("grpc_server_msg_received_total", SERVER_NAMES.received_help),
    ] {
        assert!(text.contains(&format!("# HELP {name} {help}\n")), "{name}");
        let series = of_service(name);
        assert_eq!(series.len(), methods.len(), "{name}");
        assert!(series.iter().all(|line| line.ends_with(" 0")), "{series:?}");
    }
    let handled = of_service("grpc_server_handled_total");
    assert_eq!(handled.len(), methods.len() * NUM_CODES);
    assert!(handled.iter().any(|line| {
        line.contains("grpc_code=\"DataLoss\"")
            && line.contains("grpc_method=\"StreamingInputCall\"")
            && line.contains("grpc_type=\"client_stream\"")
    }));
    assert!(text.contains(&format!(
        "# HELP grpc_server_handled_total {}\n",
        SERVER_NAMES.handled_help
    )));
    assert!(of_service("grpc_client_started_total").is_empty());
}

#[test]
fn test_split_method_name_without_service() {
    assert_eq!(split_method_name("/EmptyCall"), ("unknown", "unknown"));
    assert_eq!(
        split_method_name("/grpc.testing.TestService/EmptyCall"),
        (TEST_SERVICE, "EmptyCall")
    );
}

#[test]
fn test_method_metrics_debug() {
    let metrics = method_metrics(true, CallType::Unary, EMPTY_CALL);
    let debug = format!("{metrics:?}");
    assert!(debug.starts_with("MethodMetrics { labels: ["), "{debug}");
    assert!(debug.contains("EmptyCall"), "{debug}");
}

#[test]
#[cfg(not(target_env = "msvc"))]
fn test_method_metrics_count_without_allocating() {
    let method = "/grpc.testing.AllocationService/EmptyCall";
    method_metrics(false, CallType::Unary, method).handled_with(Code::Ok);

    let (n, ()) = allocated_bytes(|| {
        let metrics = method_metrics(false, CallType::Unary, method);
        metrics.started();
        metrics.received();
        metrics.sent();
        metrics.handled_with(Code::Ok);
    });

    assert_eq!(n, 0);
}

#[derive(Debug, Clone, Copy)]
struct Expected {
    started: u64,
    received: u64,
    sent: u64,
    code: Code,
}

impl Expected {
    fn new(started: u64, received: u64, sent: u64, code: Code) -> Self {
        Expected {
            started,
            received,
            sent,
            code,
        }
    }
}

fn assert_metrics(side: &str, call_type: CallType, method: &str, expected: Expected) {
    let text = gather();
    let value = |name: &str, code: Option<Code>| -> u64 {
        let labels = [
            format!("grpc_method=\"{method}\""),
            format!("grpc_service=\"{TEST_SERVICE}\""),
            format!("grpc_type=\"{}\"", type_label(call_type)),
        ];
        let code = code.map(|code| format!("grpc_code=\"{code}\""));
        let name = format!("grpc_{side}_{name}_total{{");
        text.lines()
            .filter(|line| line.starts_with(&name))
            .filter(|line| labels.iter().all(|label| line.contains(label.as_str())))
            .find(|line| match &code {
                Some(code) => line.contains(code.as_str()),
                None => true,
            })
            .map_or(0, |line| line.rsplit_once(' ').unwrap().1.parse().unwrap())
    };
    assert_eq!(value("started", None), expected.started, "{side} started");
    assert_eq!(
        value("msg_received", None),
        expected.received,
        "{side} received"
    );
    assert_eq!(value("msg_sent", None), expected.sent, "{side} sent");
    let handled = value("handled", Some(expected.code));
    assert_eq!(handled, expected.started, "{side} handled");
}

fn handled(side: &str, method: &str, code: Code) -> bool {
    let name = format!("grpc_{side}_handled_total{{");
    let method = format!("grpc_method=\"{method}\"");
    let code = format!("grpc_code=\"{code}\"");
    gather().lines().any(|line| {
        line.starts_with(&name)
            && line.contains(&method)
            && line.contains(&code)
            && line.ends_with(" 1")
    })
}

async fn serve(runtime: &Runtime) -> (TestServer, Rc<Connection>) {
    let service = Rc::new(TestService);
    let server = TestServer::start(runtime, service);
    let server = server.await;
    let target = format!("127.0.0.1:{}", server.port());
    let connection = Connection::new(runtime, &target, None, None, Rc::new(|_| {})).unwrap();
    (server, connection)
}

struct TestService;

impl Service for TestService {
    async fn call(&self, mut call: Call) -> grpc_compio::Status {
        let method = call.path().to_owned();
        let served = async {
            match method.as_str() {
                EMPTY_CALL => {
                    call.requests.single().await?;
                    call.responses.send_message(Bytes::new()).await?;
                    Ok(())
                }
                UNARY_CALL => {
                    call.requests.single().await?;
                    Err(Status::new(Code::InvalidArgument, "invalid"))
                }
                STREAMING_OUTPUT_CALL => {
                    call.requests.single().await?;
                    for _ in 0..3 {
                        call.responses.send_message(Bytes::new()).await?;
                    }
                    Ok(())
                }
                _ => {
                    while call.requests.message().await?.is_some() {
                        call.responses.send_message(Bytes::new()).await?;
                    }
                    Ok(())
                }
            }
        };
        match served.await {
            Ok(()) => grpc_compio::Status::ok(""),
            Err(status) => status.into(),
        }
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        match method {
            EMPTY_CALL | UNARY_CALL => Some(CallType::Unary),
            STREAMING_OUTPUT_CALL => Some(CallType::ServerStreaming),
            FULL_DUPLEX_CALL | HALF_DUPLEX_CALL | EXPIRED_CALL | CANCELED_CALL => {
                Some(CallType::BidiStreaming)
            }
            _ => None,
        }
    }
}

struct RejectingProvider;

impl AuthenticationProvider for RejectingProvider {
    fn authenticate<'a>(&'a self, _: &'a Runtime, _: &'a str) -> Authenticated<'a> {
        Box::pin(async { Err(AuthError::Unauthenticated("rejected".to_owned())) })
    }
}

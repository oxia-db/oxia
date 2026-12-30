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

#![allow(
    clippy::await_holding_lock,
    reason = "each test runs alone on its thread, which may wait for the others with ports"
)]

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::{Mutex, MutexGuard, PoisonError};

use buffa::Message;
use grpc_compio::client::Grpc;
use grpc_compio::server::{Call, Service};
use grpc_compio::service::CallType;
use http::HeaderValue;
use oxia_metrics::gather;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse};
use oxia_proto::services::{BytesCodec, MessageCodec, find_call_type};

use super::*;
use crate::tests::TestServer;

/// Echoes each message.
const ECHO: &str = "/test.Fake/Echo";
const NOTHING: &str = "/test.Fake/Nothing";
const TWICE: &str = "/test.Fake/Twice";
const HANG: &str = "/test.Fake/Hang";
const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

/// A service whose methods answer as their names say.
struct Fake {
    /// Its health, or the code that it refuses a watch of it with: by default,
    /// that of a server without a health service.
    health: Cell<Result<ServingStatus, Code>>,
    /// The headers `x-test` of the calls.
    seen: RefCell<Vec<String>>,
}

impl Fake {
    fn new() -> Rc<Self> {
        Rc::new(Fake {
            health: Cell::new(Err(Code::Unimplemented)),
            seen: RefCell::default(),
        })
    }

    async fn serve(&self, mut call: Call) -> Result<(), Status> {
        let method = call.path().to_owned();
        if method == "/grpc.health.v1.Health/Watch" {
            return self.watch(call).await;
        }
        if method == HEALTH_CHECK {
            call.requests.single().await?;
            let response = self.health.get().map(health_response);
            let response = response.map_err(|code| Status::new(code, ""))?;
            return call.responses.send_message(response).await;
        }
        let header = call.headers().get("x-test");
        let header = header.map(|value| value.to_str().unwrap().to_owned());
        self.seen.borrow_mut().extend(header);
        match name_of(&method) {
            "Hang" => std::future::pending().await,
            "List" | "KeepAlive" => {
                call.requests.single().await?;
                std::future::pending().await
            }
            "Nothing" => call.requests.single().await.map(drop),
            "Write" => {
                call.requests.single().await?;
                Err(Status::new(Code::InvalidArgument, "refused"))
            }
            "Twice" | "RangeScan" => {
                let message = call.requests.single().await?;
                call.responses.send_message(message.clone()).await?;
                call.responses.send_message(message).await
            }
            _ => {
                while let Some(message) = call.requests.message().await? {
                    call.responses.send_message(message).await?;
                }
                Ok(())
            }
        }
    }

    /// Sends the health each time that it changes.
    async fn watch(&self, mut call: Call) -> Result<(), Status> {
        let mut sent = None;
        loop {
            let status = self.health.get().map_err(|code| Status::new(code, ""))?;
            if sent != Some(status) {
                call.responses.send_message(health_response(status)).await?;
                sent = Some(status);
            }
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
    }
}

impl Service for Fake {
    async fn call(&self, call: Call) -> Status {
        let served = self.serve(call).await;
        served.err().unwrap_or_else(|| Status::new(Code::Ok, ""))
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        find_call_type(method)
    }
}

/// The answer of a health service, on the wire.
fn health_response(status: ServingStatus) -> Bytes {
    let response = HealthCheckResponse {
        status: status.into(),
        ..Default::default()
    };
    response.encode_to_bytes()
}

/// The name of `method` without its service.
fn name_of(method: &str) -> &str {
    method.rsplit_once('/').unwrap().1
}

/// Held by the tests that need a port that they free to stay free, and by those
/// that spawn a process: until the child runs its program, it has copies of this
/// process's sockets, so that a port that is freed meanwhile stays bound.
pub(crate) fn ports() -> MutexGuard<'static, ()> {
    static PORTS: Mutex<()> = Mutex::new(());
    PORTS.lock().unwrap_or_else(PoisonError::into_inner)
}

async fn start(fake: &Rc<Fake>) -> TestServer {
    TestServer::start(Rc::clone(fake)).await
}

fn target_of(server: &TestServer) -> String {
    format!("127.0.0.1:{}", server.port())
}

async fn call(client: &Client, method: &str) -> Result<Bytes, Code> {
    let timeout = Some(Duration::from_secs(5));
    let answered = client.invoke(method, Bytes::from("a"), HeaderMap::new(), timeout);
    answered.await.map_err(|status| status.code())
}

/// Waits until `client` answers `expected`, for 10 s at most.
async fn until(client: &Client, expected: Result<Bytes, Code>) {
    let answered = async {
        while call(client, ECHO).await != expected {
            oxia_rt::sleep(Duration::from_millis(5)).await;
        }
    };
    let answered = oxia_rt::timeout(Duration::from_secs(10), answered).await;
    assert!(answered.is_ok(), "not {expected:?} after 10 s");
}

/// A server without the health service is called.
#[compio::test]
async fn test_client_invoke() {
    let server = start(&Fake::new()).await;
    let pool = ClientPool::new(None, None);
    let client = pool.client(&target_of(&server)).unwrap();
    assert_eq!(call(&client, ECHO).await, Ok(Bytes::from("a")));
    // One response, no more and no less
    assert_eq!(call(&client, NOTHING).await, Err(Code::Internal));
    assert_eq!(call(&client, TWICE).await, Err(Code::Internal));

    let timeout = Some(Duration::from_millis(20));
    let late = client.invoke(HANG, Bytes::new(), HeaderMap::new(), timeout);
    assert_eq!(late.await.unwrap_err().code(), Code::DeadlineExceeded);
    server.close().await;
}

/// Metadata past gRPC C++'s 16 KiB, such as a large bearer token, goes
/// through, as grpc-go takes up to 16 MiB.
#[compio::test]
async fn test_client_invoke_sends_metadata_as_large_as_grpc_go_takes() {
    let server = start(&Fake::new()).await;
    let pool = ClientPool::new(None, None);
    let client = pool.client(&target_of(&server)).unwrap();
    let mut headers = HeaderMap::new();
    let large = HeaderValue::try_from("a".repeat(20 << 10)).unwrap();
    headers.insert("x-large", large);
    let answered = client.invoke(ECHO, Bytes::from("a"), headers, None);
    assert_eq!(answered.await.unwrap(), "a");
    server.close().await;
}

/// A handler that doesn't read holds its client back at the window of 65,535
/// bytes that Oxia's servers set (routing §8), where grpc-compio's own is
/// 1 MiB.
#[compio::test]
async fn test_client_open_holds_back_a_sender_that_the_server_doesnt_read() {
    const WINDOW: usize = 65_535;
    let server = start(&Fake::new()).await;
    let pool = ClientPool::new(None, None);
    let client = pool.client(&target_of(&server)).unwrap();
    let stream = client.open(HANG, HeaderMap::new(), None);
    let stream = stream.await.unwrap();
    let mut sent = 0;
    let message = Bytes::from(vec![0; 16 * 1024]);
    while let Ok(taken) = oxia_rt::timeout(
        Duration::from_millis(200),
        stream.send_message(message.clone()),
    )
    .await
    {
        taken.unwrap();
        sent += message.len();
        // The client buffers what it takes past the window: less than
        // another window
        assert!(sent < 2 * WINDOW, "it sent {sent} bytes");
    }
    drop(stream);
    server.close().await;
}

/// The pool asks for its headers at each call.
#[compio::test]
async fn test_client_pool_adds_its_headers() {
    let fake = Fake::new();
    let server = start(&fake).await;
    let calls = Cell::new(0);
    let headers: HeadersOf = Rc::new(move || {
        calls.set(calls.get() + 1);
        vec![("x-test", calls.get().to_string())]
    });
    let pool = ClientPool::new(None, Some(headers));
    let client = pool.client(&target_of(&server)).unwrap();
    for _ in 0..2 {
        call(&client, ECHO).await.unwrap();
    }
    assert_eq!(fake.seen.take(), ["1", "2"]);

    let malformed: HeadersOf = Rc::new(|| vec![("x-test", "\n".to_owned())]);
    let pool = ClientPool::new(None, Some(malformed));
    let client = pool.client(&target_of(&server)).unwrap();
    assert_eq!(call(&client, ECHO).await, Err(Code::Internal));
    server.close().await;
}

/// A generated client on the client of a pool sends the headers of the pool, and takes responses
/// as long as Oxia's, not only the 4 MiB that is its own limit.
#[compio::test]
async fn test_client_pool_under_a_generated_client() {
    let fake = Fake::new();
    let server = start(&fake).await;
    let headers: HeadersOf = Rc::new(|| vec![("x-test", "of the pool".to_owned())]);
    let pool = ClientPool::new(None, Some(headers));
    let client = Grpc::new(pool.client(&target_of(&server)).unwrap());
    let large = Bytes::from(vec![1; 5 << 20]);
    let echoed = client.unary(Request::new(large.clone()), ECHO, BytesCodec);
    assert!(echoed.await.unwrap().into_inner() == large);
    assert_eq!(fake.seen.take(), ["of the pool"]);
    server.close().await;
}

/// The generated client fails a response that doesn't decode as grpc-go's does.
#[compio::test]
async fn test_generated_client_refuses_a_response_that_does_not_decode() {
    let server = start(&Fake::new()).await;
    let pool = ClientPool::new(None, None);
    let client = Grpc::new(pool.client(&target_of(&server)).unwrap());
    // Echoed, it is no response: the first field of that isn't a string
    let request = HealthCheckRequest {
        service: "a".to_owned(),
        ..HealthCheckRequest::default()
    };
    let codec = MessageCodec::<HealthCheckRequest, HealthCheckResponse>::default();
    let echoed = client.unary(Request::new(request), ECHO, codec);
    let status = echoed.await.unwrap_err();
    assert_eq!(status.code(), Code::Internal);
    let message = status.message();
    assert!(
        message.starts_with("grpc: failed to unmarshal the received message: "),
        "{message}"
    );
    server.close().await;
}

#[compio::test]
async fn test_client_pool_refuses_malformed_targets() {
    let pool = ClientPool::new(None, None);
    let client = pool.client("tls://localhost:1").unwrap();
    assert_eq!(format!("{client:?}"), "Client { .. }");
    assert_eq!(format!("{pool:?}"), "ClientPool { channels: 1, .. }");
    // No name of a certificate
    let status = pool.client("tls://a..b:1").unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    for target in [
        "",
        "localhost",
        "http://localhost:1",
        "a@localhost:1",
        "a b:1",
    ] {
        let status = pool.client(target).unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{target}");
    }
}

/// A server behind a proxy, which keeps the first connection open once the server it led to is gone:
/// HTTP/2 still answers its pings, but no call is answered on it any more. A new connection goes to a
/// server that answers.
#[derive(Default)]
struct Proxied {
    first: Cell<Option<SocketAddr>>,
    is_gone: Cell<bool>,
    /// How many health checks fail before one is answered.
    failures: u32,
    checks: Cell<u32>,
}

impl Service for Proxied {
    async fn call(&self, mut call: Call) -> Status {
        let client = call.remote_addr();
        let first = self.first.get().or(client);
        self.first.set(first);
        let served = async {
            if call.path() == HEALTH_CHECK {
                self.checks.set(self.checks.get() + 1);
                if !self.checks.get().is_multiple_of(self.failures + 1) {
                    return Err(Status::unavailable("the server is busy"));
                }
            }
            if call.path() == "/grpc.health.v1.Health/Watch" {
                return Err(Status::unimplemented(""));
            }
            while let Some(message) = call.requests.message().await? {
                call.responses.send_message(message).await?;
            }
            Ok(())
        };
        let gone = async {
            while client != first || !self.is_gone.get() {
                oxia_rt::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            biased;
            () = gone => std::future::pending().await,
            served = served => served.err().unwrap_or_else(|| Status::new(Code::Ok, "")),
        }
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        find_call_type(method)
    }
}

/// As Go's `TestClientPool_RemovesConnectionWhenHealthPingHangs`, and
/// `TestClientPoolRemoveConnectionKeepsOtherTargets`: both kinds of pools drop a connection that answers
/// no call. The calls that are left on it end, and the next one goes on a new connection.
#[compio::test]
async fn test_client_pool_drops_a_connection_that_answers_no_call() {
    for checks_health in [true, false] {
        let proxied = Rc::new(Proxied::default());
        let server = TestServer::start(Rc::clone(&proxied)).await;
        let other = start(&Fake::new()).await;
        let mut pool = ClientPool::new(None, None);
        pool.checks_health = checks_health;
        pool.check_interval = Duration::from_millis(50);
        pool.check_timeout = Duration::from_millis(50);
        let client = pool.client(&target_of(&server)).unwrap();
        let stream = client.open(ECHO, HeaderMap::new(), None).await.unwrap();
        stream.send_message(Bytes::from("a")).await.unwrap();
        assert_eq!(stream.message().await.unwrap().unwrap(), "a");
        let kept = pool.client(&target_of(&other)).unwrap();
        let kept = kept.open(ECHO, HeaderMap::new(), None).await.unwrap();

        proxied.is_gone.set(true);
        let ended = oxia_rt::timeout(Duration::from_secs(10), stream.message()).await;
        let ended = ended.expect("the connection is dropped");
        assert_eq!(ended.unwrap_err().code(), Code::Cancelled);
        let client = pool.client(&target_of(&server)).unwrap();
        assert_eq!(call(&client, ECHO).await, Ok(Bytes::from("a")));

        kept.send_message(Bytes::from("b")).await.unwrap();
        assert_eq!(kept.message().await.unwrap().unwrap(), "b");
        drop((stream, kept, pool));
        server.close().await;
        other.close().await;
    }
}

/// As Go's `TestClientPool_KeepsConnectionOnTransientHealthFailures`, and
/// `TestClientPool_RemovesConnectionAfterConsecutiveHealthFailures`: only so many failures in a row drop
/// a connection, as a server that is busy misses a check.
#[compio::test]
async fn test_client_pool_drops_a_connection_after_consecutive_failures() {
    for (failures, is_kept) in [(MAX_FAILED_CHECKS - 1, true), (MAX_FAILED_CHECKS, false)] {
        let proxied = Rc::new(Proxied {
            failures,
            ..Proxied::default()
        });
        let server = TestServer::start(Rc::clone(&proxied)).await;
        let mut pool = ClientPool::new(None, None);
        pool.check_interval = Duration::from_millis(5);
        let client = pool.client(&target_of(&server)).unwrap();
        let stream = client.open(ECHO, HeaderMap::new(), None).await.unwrap();
        let checked = async {
            while proxied.checks.get() < 4 * MAX_FAILED_CHECKS {
                oxia_rt::sleep(Duration::from_millis(1)).await;
            }
        };
        let ended = tokio::select! {
            ended = stream.message() => Some(ended.unwrap_err().code()),
            () = checked => None,
            () = oxia_rt::sleep(Duration::from_secs(10)) => panic!("the pool checks nothing"),
        };
        assert_eq!(ended, (!is_kept).then_some(Code::Cancelled), "{failures}");
        drop(stream);
        server.close().await;
    }
}

/// A channel dials again once its server is back.
#[compio::test]
async fn test_client_reconnects_to_a_restarted_server() {
    let _ports = ports();
    let fake = Fake::new();
    let server = start(&fake).await;
    let target = target_of(&server);
    let pool = ClientPool::new(None, None);
    let client = pool.client(&target).unwrap();
    call(&client, ECHO).await.unwrap();
    let port = server.port();
    server.close().await;
    assert_eq!(call(&client, ECHO).await, Err(Code::Unavailable));

    let server = TestServer::start_on(port, fake, None).await;
    until(&client, Ok(Bytes::from("a"))).await;
    server.close().await;
}

/// The calls fail while the server says that it doesn't serve, and go once it
/// does again.
#[compio::test]
async fn test_client_pool_watches_the_health() {
    let fake = Fake::new();
    fake.health.set(Ok(ServingStatus::SERVING));
    let server = start(&fake).await;
    let pool = ClientPool::new(None, None);
    let client = pool.client(&target_of(&server)).unwrap();
    for (status, expected) in [
        (ServingStatus::SERVING, Ok(Bytes::from("a"))),
        (ServingStatus::NOT_SERVING, Err(Code::Unavailable)),
        (ServingStatus::SERVING, Ok(Bytes::from("a"))),
    ] {
        fake.health.set(Ok(status));
        until(&client, expected).await;
    }
    pool.close();
    server.close().await;
}

/// A server that refuses the watch of its health, as one that closes does, gets
/// no call, not even from a client that is new to it. The calls go once it says
/// that it serves.
#[compio::test]
async fn test_client_pool_calls_no_server_that_refuses_its_watch() {
    let fake = Fake::new();
    fake.health.set(Err(Code::Unavailable));
    let server = start(&fake).await;
    let pool = ClientPool::new(None, None);
    let client = pool.client(&target_of(&server)).unwrap();
    for _ in 0..2 {
        assert_eq!(call(&client, ECHO).await, Err(Code::Unavailable));
    }
    fake.health.set(Ok(ServingStatus::SERVING));
    until(&client, Ok(Bytes::from("a"))).await;
    pool.close();
    server.close().await;
}

/// Without the checks of its health, a server that says that it doesn't serve is called, and answers
/// so itself.
#[compio::test]
async fn test_client_pool_without_health_checks_calls_a_server_that_does_not_serve() {
    let fake = Fake::new();
    fake.health.set(Ok(ServingStatus::NOT_SERVING));
    let server = start(&fake).await;
    let pool = ClientPool::new(None, None).without_health_checks();
    let client = pool.client(&target_of(&server)).unwrap();
    let response = client.invoke(HEALTH_CHECK, Bytes::new(), HeaderMap::new(), None);
    let response = HealthCheckResponse::decode_from_slice(&response.await.unwrap()).unwrap();
    assert_eq!(response.status, ServingStatus::NOT_SERVING);
    assert_eq!(call(&client, ECHO).await, Ok(Bytes::from("a")));
    pool.close();
    server.close().await;
}

/// Without the checks of its health, the calls to a server that is gone fail at once, and go within
/// about a second once it is back.
#[compio::test]
async fn test_client_pool_without_health_checks_reaches_a_server_that_is_back() {
    let _ports = ports();
    let fake = Fake::new();
    let server = start(&fake).await;
    let pool = ClientPool::new(None, None).without_health_checks();
    let client = pool.client(&target_of(&server)).unwrap();
    call(&client, ECHO).await.unwrap();
    let port = server.port();
    server.close().await;
    for _ in 0..3 {
        // Far sooner than its own limit
        let failed = oxia_rt::timeout(Duration::from_secs(1), call(&client, ECHO)).await;
        assert_eq!(failed.unwrap(), Err(Code::Unavailable));
        oxia_rt::sleep(Duration::from_millis(50)).await;
    }

    let server = TestServer::start_on(port, fake, None).await;
    let back = until(&client, Ok(Bytes::from("a")));
    // The longest wait between two dials is 1 s, and a fifth of it at random
    let back = oxia_rt::timeout(Duration::from_secs(3), back).await;
    assert!(back.is_ok(), "not reached after 3 s");
    pool.close();
    server.close().await;
}

/// A pool that closes cancels its calls, with or without the checks of the health: no other end of a
/// connection does.
#[compio::test]
async fn test_client_pool_close_ends_the_calls() {
    let server = start(&Fake::new()).await;
    for pool in [
        ClientPool::new(None, None),
        ClientPool::new(None, None).without_health_checks(),
    ] {
        let client = pool.client(&target_of(&server)).unwrap();
        let stream = client.open(HANG, HeaderMap::new(), None);
        let stream = stream.await.unwrap();
        pool.close();
        assert_eq!(stream.message().await.unwrap_err().code(), Code::Cancelled);
        let status = stream.send_message(Bytes::new()).await.unwrap_err();
        assert_eq!(status.code(), Code::Cancelled);
        assert_eq!(call(&client, ECHO).await, Err(Code::Cancelled));
    }
    server.close().await;
}

/// Both sides count the calls of Oxia's methods, under Go's names.
#[compio::test]
async fn test_calls_are_counted() {
    let _ports = ports();
    let server = start(&Fake::new()).await;
    let pool = ClientPool::new(None, None);
    let client = pool.client(&target_of(&server)).unwrap();
    // None of Oxia's: neither side counts it
    call(&client, ECHO).await.unwrap();
    call(&client, WRITE).await.unwrap_err();
    call(&client, CLOSE_SESSION).await.unwrap();
    // The client that waits for the answer goes away
    {
        let mut abandoned = pin!(call(&client, KEEP_ALIVE));
        while count("server_msg_received", "KeepAlive", "unary", "") == 0 {
            let waited = oxia_rt::timeout(Duration::from_millis(1), abandoned.as_mut());
            assert!(waited.await.is_err());
        }
    }

    let open = |method| client.open(method, HeaderMap::new(), None);
    let stream = open(RANGE_SCAN).await.unwrap();
    stream.send_last_message(Bytes::from("a")).await.unwrap();
    while stream.message().await.unwrap().is_some() {}
    let stream = open(WRITE_STREAM).await.unwrap();
    for _ in 0..2 {
        stream.send_message(Bytes::from("a")).await.unwrap();
        stream.message().await.unwrap().unwrap();
    }
    stream.close_send();
    assert!(stream.message().await.unwrap().is_none());

    let stream = open(REPLICATE).await.unwrap();
    stream.send_message(Bytes::from("a")).await.unwrap();
    stream.message().await.unwrap().unwrap();
    drop(stream);
    for (method, rpc_type) in [("KeepAlive", "unary"), ("Replicate", "bidi_stream")] {
        until_counted("server_handled", method, rpc_type, "Canceled").await;
    }

    // Closed, the pool ends the call before it is read
    let stream = open(LIST).await.unwrap();
    stream.send_last_message(Bytes::from("a")).await.unwrap();
    until_counted("server_msg_received", "List", "server_stream", "").await;
    pool.close();
    assert_eq!(stream.message().await.unwrap_err().code(), Code::Cancelled);
    until_counted("server_handled", "List", "server_stream", "Canceled").await;
    server.close().await;

    // The calls that reach no server
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let target = free.local_addr().unwrap().to_string();
    drop(free);
    let pool = ClientPool::new(None, None);
    let client = pool.client(&target).unwrap();
    assert_eq!(call(&client, TRUNCATE).await, Err(Code::Unavailable));
    let timeout = Some(Duration::ZERO);
    let unopened = client.open(SEND_SNAPSHOT, HeaderMap::new(), timeout);
    assert_eq!(unopened.await.unwrap_err().code(), Code::DeadlineExceeded);
    // Each side's: started, messages of the request, of the response, handled
    for (method, rpc_type, code, server, client) in COUNTED {
        let of = |counter: &str, code: &str| count(counter, method, rpc_type, code);
        let counted = [
            of("server_started", ""),
            of("server_msg_received", ""),
            of("server_msg_sent", ""),
            of("server_handled", code),
        ];
        assert_eq!(counted, server, "{method} {code}, by the server");
        let counted = [
            of("client_started", ""),
            of("client_msg_sent", ""),
            of("client_msg_received", ""),
            of("client_handled", code),
        ];
        assert_eq!(counted, client, "{method} {code}, by the client");
    }
    // Nor the client the health that its channels watch
    assert_eq!(count("client_started", "Watch", "server_stream", ""), 0);
    assert!(!gather().contains("test.Fake"));
}

const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
const CLOSE_SESSION: &str = "/io.oxia.proto.v1.OxiaClient/CloseSession";
const KEEP_ALIVE: &str = "/io.oxia.proto.v1.OxiaClient/KeepAlive";
const RANGE_SCAN: &str = "/io.oxia.proto.v1.OxiaClient/RangeScan";
const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
const LIST: &str = "/io.oxia.proto.v1.OxiaClient/List";
const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";
const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";

/// The counts of a side: the calls started, the messages of their requests and
/// of their responses, and the calls that ended with the code.
type Counts = [u64; 4];

/// The method and the type of the calls that `test_calls_are_counted` makes,
/// the code of their end, and the counts of the server and of the client.
#[rustfmt::skip]
const COUNTED: [(&str, &str, &str, Counts, Counts); 9] = [
    ("Write", "unary", "InvalidArgument", [1, 1, 0, 1], [1, 1, 0, 1]),
    ("CloseSession", "unary", "OK", [1, 1, 1, 1], [1, 1, 1, 1]),
    ("RangeScan", "server_stream", "OK", [1, 1, 2, 1], [1, 1, 2, 1]),
    ("WriteStream", "bidi_stream", "OK", [1, 2, 2, 1], [1, 2, 2, 1]),
    // A client that drops a call doesn't count its end
    ("KeepAlive", "unary", "Canceled", [1, 1, 0, 1], [1, 1, 0, 0]),
    ("Replicate", "bidi_stream", "Canceled", [1, 1, 1, 1], [1, 1, 1, 0]),
    ("List", "server_stream", "Canceled", [1, 1, 0, 1], [1, 1, 0, 1]),
    ("SendSnapshot", "client_stream", "DeadlineExceeded", [0, 0, 0, 0], [1, 0, 0, 1]),
    // The request of a unary call counts as sent, even if it isn't
    ("Truncate", "unary", "Unavailable", [0, 0, 0, 0], [1, 1, 0, 1]),
];

/// Waits until a counter of the calls to `method` isn't 0.
async fn until_counted(counter: &str, method: &str, rpc_type: &str, code: &str) {
    while count(counter, method, rpc_type, code) == 0 {
        oxia_rt::sleep(Duration::from_millis(1)).await;
    }
}

/// The value of a counter of the calls to `method`, 0 without one.
fn count(counter: &str, method: &str, rpc_type: &str, code: &str) -> u64 {
    let name = format!("grpc_{counter}_total{{");
    let method = format!("grpc_method=\"{method}\"");
    let rpc_type = format!("grpc_type=\"{rpc_type}\"");
    let code = match code {
        "" => String::new(),
        code => format!("grpc_code=\"{code}\""),
    };
    let text = gather();
    let line = text.lines().find(|line| {
        line.starts_with(&name)
            && [&method, &rpc_type, &code]
                .iter()
                .all(|label| line.contains(*label))
    });
    line.map_or(0, |line| line.rsplit_once(' ').unwrap().1.parse().unwrap())
}

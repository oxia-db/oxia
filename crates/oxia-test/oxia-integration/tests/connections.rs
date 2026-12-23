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

//! The connections of Oxia's gRPC (`oxia_rpc`) where they need virtual time
//! and machines of their own (docs/rust/5-testing.md §5, E-KEEPALIVE,
//! E-READDRESS and E-DIAL): a server that runs as a process on a simulated
//! machine, the test's code outside it, and a network between them that fails
//! on command.

#![cfg(compio_sim)]

use std::future::{Future, pending};
use std::io;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio_sim::machine::{self, Machine};
use compio_sim::net::{self, Group};
use compio_sim::process::{self, Process};
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use http::HeaderMap;
use oxia_error::{Code, Status};
use oxia_metrics::grpc::RpcType;
use oxia_rpc::client;
use oxia_rpc::client_pool::ClientPool;
use oxia_rpc::connection::Connection;
use oxia_rpc::grpc::MAX_GRPC_FRAME_SIZE;
use oxia_rpc::grpc_server::{Call, GrpcServer, Service};
use oxia_rt::Runtime;

/// The port that the servers of the machines listen on.
const PORT: u16 = 6649;

/// How often a server takes the pings of a client, as Go's
/// `keepalive.EnforcementPolicy{MinTime: 5 * time.Second}` does.
const GO_KEEP_ALIVE_MIN_TIME: Duration = Duration::from_secs(5);

/// The method of [`Fake`] that echoes its request.
const UNARY: &str = "/test.Fake/Unary";
/// The method of [`Fake`] that never answers.
const HANG: &str = "/test.Fake/Hang";

/// As Go's `TestConnectionReconnectsToNewAddressOfRestartedServer`: the name
/// of the target is looked up on each dial, so the connection reaches a
/// server that restarted on another machine once the name moved there.
#[test]
fn test_connection_reconnects_to_new_address_of_restarted_server() {
    simulated(
        "test_connection_reconnects_to_new_address_of_restarted_server",
        |runtime| async move {
            let old = machine::add("old", machine::add_datacenter());
            let new = machine::add("new", machine::add_datacenter());
            net::add_host("oxia.test", old.ip());
            let server = serve_on(old);
            let connection = connect(&runtime, &format!("oxia.test:{PORT}"));
            until_answered(&runtime, &connection).await;

            process::kill(server);
            net::remove_host("oxia.test");
            net::add_host("oxia.test", new.ip());
            let _server = serve_on(new);
            until_answered(&runtime, &connection).await;
        },
    );
}

/// The channel of a pool dials a server that went away again every second at
/// least, however long it was away, so that its calls go through about a second
/// after it is back: gRPC's own backoff would have grown to 6 s by then, and
/// grows to 2 minutes.
#[test]
fn test_client_pool_reaches_a_server_soon_after_an_outage() {
    simulated(
        "test_client_pool_reaches_a_server_soon_after_an_outage",
        |runtime| async move {
            let machine = machine::add("server", machine::add_datacenter());
            let server = serve_on(machine);
            let pool = client::ClientPool::new(None, None);
            let client = pool.connect(&target_of(machine)).unwrap();
            let unary = || client.invoke(UNARY, Bytes::new(), HeaderMap::new(), None);
            unary().await.unwrap();

            process::kill(server);
            let outage = runtime.now();
            while runtime.now() - outage < Duration::from_secs(10) {
                assert_eq!(unary().await.unwrap_err().code(), Code::Unavailable);
                runtime.sleep(Duration::from_millis(100)).await;
            }
            let _server = serve_on(machine);
            let back = runtime.now();
            while unary().await.is_err() {
                runtime.sleep(Duration::from_millis(10)).await;
            }

            // A second, with gRPC's jitter of 20%, and the dial
            let waited = runtime.now() - back;
            assert!(waited <= Duration::from_millis(1300), "{waited:?}");
        },
    );
}

/// With a call open and the server's answers lost, the connection pings once
/// it has read nothing for 10 s, and fails its calls with `Unavailable` when
/// no answer comes within 3 s, as grpc-go's keep-alive with Oxia's settings.
#[test]
fn test_connection_keepalive_fails_a_connection_whose_server_doesnt_answer() {
    simulated(
        "test_connection_keepalive_fails_a_connection_whose_server_doesnt_answer",
        |runtime| async move {
            let server = machine::add("server", machine::add_datacenter());
            let _process = serve_on(server);
            let connection = connect(&runtime, &target_of(server));
            until_answered(&runtime, &connection).await;
            let stream = connection
                .new_stream(HANG, RpcType::BidiStream, HeaderMap::new(), None)
                .await
                .unwrap();
            let started = runtime.now();
            net::partition(Group::outside(), server);

            let status = stream.recv_msg().await.unwrap_err();

            assert_eq!(status.code(), Code::Unavailable, "{status}");
            let waited = runtime.now() - started;
            assert!(waited >= Duration::from_secs(10), "{waited:?}");
            assert!(waited <= Duration::from_secs(14), "{waited:?}");
        },
    );
}

/// The server takes the pings of Oxia's clients, one every 10 s, which its
/// policy allows from 5 s, with no call open too: an idle connection stays
/// up, and its call open as long as it waits.
#[test]
fn test_connection_keepalive_keeps_a_connection_whose_server_answers() {
    simulated(
        "test_connection_keepalive_keeps_a_connection_whose_server_answers",
        |runtime| async move {
            let server = machine::add("server", machine::add_datacenter());
            let _process = serve_on(server);
            let connection = connect(&runtime, &target_of(server));
            until_answered(&runtime, &connection).await;
            let stream = connection
                .new_stream(HANG, RpcType::BidiStream, HeaderMap::new(), None)
                .await
                .unwrap();
            let received = runtime.timeout(Duration::from_secs(120), stream.recv_msg());
            assert!(received.await.is_err(), "the call ended");
            drop(stream);
            runtime.sleep(Duration::from_secs(120)).await;
            invoke(&connection, UNARY).await.unwrap();
        },
    );
}

/// A dial that the server never answers fails with `Unavailable` after
/// grpc-go's 20 s.
#[test]
fn test_connection_invoke_fails_with_unavailable_when_the_dial_times_out() {
    simulated(
        "test_connection_invoke_fails_with_unavailable_when_the_dial_times_out",
        |runtime| async move {
            let server = machine::add("server", machine::add_datacenter());
            let _process = serve_on(server);
            net::partition(Group::outside(), server);
            let target = target_of(server);
            let connection = connect(&runtime, &target);
            let started = runtime.now();

            let status = invoke(&connection, UNARY).await.unwrap_err();

            assert_eq!(status.code(), Code::Unavailable, "{status}");
            assert!(status.message().contains(&target), "{status}");
            let waited = runtime.now() - started;
            assert!(waited >= Duration::from_secs(20), "{waited:?}");
        },
    );
}

/// The server takes pings as often as every 5 s, with no call open, as Go's
/// `EnforcementPolicy` does, so Oxia's clients, which ping every 10 s even
/// when idle, keep their connections; a client that pings more often loses
/// its connection, which the server ends with GOAWAY `too_many_pings`.
#[test]
fn test_grpc_server_start_takes_the_pings_of_oxias_clients() {
    simulated(
        "test_grpc_server_start_takes_the_pings_of_oxias_clients",
        |runtime| async move {
            let server =
                GrpcServer::start(&runtime, "test", "127.0.0.1:0", Rc::new(Fake), None, None);
            let server = server.await.unwrap();
            let pinging = |interval| {
                Endpoint::from_shared(format!("http://127.0.0.1:{}", server.port()))
                    .unwrap()
                    .http2_keep_alive_interval(interval)
                    .keep_alive_while_idle(true)
                    .http2_max_pings_without_data(None)
                    .connect_lazy()
            };

            // Idle, at Go's limit: as many pings as make the three strikes after
            // which a stricter server sends GOAWAY
            let at_the_limit = pinging(GO_KEEP_ALIVE_MIN_TIME + Duration::from_millis(100));
            assert!(call(&at_the_limit, UNARY, b"before").await.is_ok());
            runtime.sleep(GO_KEEP_ALIVE_MIN_TIME * 4).await;
            assert_eq!(
                call(&at_the_limit, UNARY, b"after").await.unwrap(),
                vec![Bytes::from("after")]
            );

            // More often: the server ends the connection after a few strikes,
            // with the call that it carries
            let too_often = pinging(Duration::from_millis(100));
            let hung = call(&too_often, HANG, b"");
            let status = runtime.timeout(Duration::from_secs(60), hung).await;
            let status = status
                .expect("the server keeps the connection")
                .unwrap_err();
            assert_eq!(status.code(), Code::Unavailable, "{status}");
            server.close().await;
        },
    );
}

/// A service whose methods answer as their names say.
struct Fake;

impl Fake {
    async fn serve(mut call: Call) -> Result<(), Status> {
        match call.method() {
            UNARY => {
                let message = call.requests.single().await?;
                call.responses.send(message).await
            }
            HANG => pending().await,
            method => Err(Status::new(
                Code::Unimplemented,
                format!("unknown method {method}"),
            )),
        }
    }
}

impl Service for Fake {
    async fn call(&self, call: Call) -> Status {
        match Fake::serve(call).await {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(status) => status,
        }
    }
}

/// Runs `test`, the test `name`, as a simulated test of the harness, with the
/// logs, from the debug level, going nowhere: so that they are written.
fn simulated<F, Fut>(name: &str, test: F)
where
    F: Fn(Runtime) -> Fut + Sync,
    Fut: Future<Output = ()>,
{
    // With a second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(io::sink)
        .finish();
    tracing::subscriber::with_default(subscriber, || oxia_integration::test(name, test));
}

/// The target of the server of `machine`.
fn target_of(machine: Machine) -> String {
    format!("{}:{PORT}", machine.ip())
}

/// Starts a process on `machine` that serves a [`Fake`] on [`PORT`] until it
/// is killed.
fn serve_on(machine: Machine) -> Process {
    process::spawn_on(machine, "server", || async {
        let runtime = Runtime::compio();
        let address = format!("0.0.0.0:{PORT}");
        let started = GrpcServer::start(&runtime, "test", &address, Rc::new(Fake), None, None);
        let _server = started.await.expect("the server starts");
        pending::<()>().await;
    })
}

/// A connection to `target`, from a pool of its own.
fn connect(runtime: &Runtime, target: &str) -> Rc<Connection> {
    ClientPool::new(runtime, None, None)
        .replication_rpc(target)
        .expect("a target of host:port")
}

/// Calls `method` of [`Fake`] with an empty request.
async fn invoke(connection: &Connection, method: &str) -> Result<Bytes, Status> {
    connection
        .invoke(method, Bytes::new(), HeaderMap::new(), None)
        .await
}

/// Calls [`UNARY`] on `connection` until it answers, for 3 s at most: about
/// gRPC's backoff of a redial, 1 s with a jitter of 20%.
async fn until_answered(runtime: &Runtime, connection: &Connection) {
    for _ in 0..300 {
        if invoke(connection, UNARY).await.is_ok() {
            return;
        }
        runtime.sleep(Duration::from_millis(10)).await;
    }
    panic!("no answer after 3 s");
}

/// Calls `method` on `channel` with `message`, and returns the messages of
/// its response, or its status.
async fn call(channel: &Channel, method: &str, message: &[u8]) -> Result<Vec<Bytes>, Status> {
    let request = grpc_compio::Request::new(());
    let stream = channel.call(method, request, MAX_GRPC_FRAME_SIZE).await?;
    stream.send_message(Bytes::copy_from_slice(message)).await?;
    stream.close_send();
    let mut messages = Vec::new();
    while let Some(message) = stream.message().await? {
        messages.push(message);
    }
    Ok(messages)
}

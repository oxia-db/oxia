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

//! The tests that need machines of their own, on compio-sim: the server runs
//! as a process on a simulated machine, the test's code outside it, and the
//! network between them fails on command.

use std::future::pending;
use std::time::Duration;

use compio_sim::machine::{self, Machine};
use compio_sim::net::{self, Group};
use compio_sim::process::{self, Process};
use http::HeaderMap;
use oxia_runtime::Runtime;

use super::fixtures::*;
use crate::rpc::grpc::Code;
use crate::rpc::grpc_server::GrpcServer;
use crate::rpc::grpcmetrics::RpcType;

/// The port that the servers of the machines listen on.
const PORT: u16 = 6649;

/// As Go's `TestConnectionReconnectsToNewAddressOfRestartedServer`: the name
/// of the target is looked up on each dial, so the connection reaches a
/// server that restarted on another machine once the name moved there.
#[test]
fn test_connection_reconnects_to_new_address_of_restarted_server() {
    run(|runtime| async move {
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
    });
}

/// With a call open and the server's answers lost, the connection pings once
/// it has read nothing for 10 s, and fails its calls with `Unavailable` when
/// no answer comes within 3 s, as grpc-go's keep-alive with Oxia's settings.
#[test]
fn test_connection_keepalive_fails_a_connection_whose_server_doesnt_answer() {
    run(|runtime| async move {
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
    });
}

/// The server takes the pings of Oxia's clients, one every 10 s, which its
/// policy allows from 5 s, with no call open too: an idle connection stays
/// up, and its call open as long as it waits.
#[test]
fn test_connection_keepalive_keeps_a_connection_whose_server_answers() {
    run(|runtime| async move {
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
    });
}

/// A connection that the network resets fails its open calls with
/// `Unavailable`, and the next call dials again.
#[test]
fn test_connection_fails_the_call_when_the_connection_resets() {
    run(|runtime| async move {
        let server = machine::add("server", machine::add_datacenter());
        let _process = serve_on(server);
        let connection = connect(&runtime, &target_of(server));
        until_answered(&runtime, &connection).await;
        let stream = connection
            .new_stream(HANG, RpcType::BidiStream, HeaderMap::new(), None)
            .await
            .unwrap();

        net::reset(Group::outside(), server);

        let status = stream.recv_msg().await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status}");
        until_answered(&runtime, &connection).await;
    });
}

/// A dial that the server never answers fails with `Unavailable` after
/// grpc-go's 20 s.
#[test]
fn test_connection_invoke_fails_with_unavailable_when_the_dial_times_out() {
    run(|runtime| async move {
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
    });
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
        let started = GrpcServer::start(&runtime, "test", &address, Fake::new(), None, None);
        let _server = started.await.unwrap();
        pending::<()>().await;
    })
}

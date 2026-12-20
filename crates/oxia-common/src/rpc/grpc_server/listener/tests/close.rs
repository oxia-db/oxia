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

use std::cell::Cell;
use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdListener};
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::TcpStream;
use compio_tls::rustls::ClientConnection;
use compio_tls::rustls::pki_types::ServerName;
use http::HeaderMap;
use oxia_runtime::Runtime;

use super::fixtures::*;
use crate::rpc::grpc::Code;
use crate::rpc::grpc_server::GrpcServer;
use crate::security::TlsOptions;
use crate::security::tests::TempDir;

/// As Go's `TestGrpcServer_CloseBeforeServeStarts`: a server closed before
/// its task first runs closes.
#[test]
fn test_grpc_server_close_before_serve_starts() {
    simulate(|runtime| async move {
        for _ in 0..100 {
            start(&runtime, "localhost:0").await.close().await;
        }
    });
}

/// As Go's `TestGrpcServerCloseReleasesPort`: the port is free once a server
/// is closed, whether the server closes before its task runs, or while an
/// accept waits.
#[test]
#[cfg_attr(
    compio_sim,
    ignore = "compio-sim#28: a listener from from_std frees its address only once time passes"
)]
fn test_grpc_server_close_releases_port() {
    simulate(|runtime| async move {
        for accepting in [false, true] {
            for _ in 0..100 {
                let server = start(&runtime, "127.0.0.1:0").await;
                if accepting {
                    runtime.sleep(Duration::from_millis(1)).await;
                }
                let port = server.port();
                server.close().await;
                let again = format!("127.0.0.1:{port}");
                let started =
                    GrpcServer::start(&runtime, "again", &again, Echo::new(&runtime), None, None);
                match started.await {
                    Ok(again) => again.close().await,
                    Err(error) => {
                        panic!("port {port} is bound after close, accepting {accepting}: {error}")
                    }
                }
            }
        }
    });
}

/// Close stops accepting at once, and waits for the calls open then, whose
/// clients are told to open no more. The port is free for a new server, as
/// with Go's `SO_REUSEADDR`, while the call runs.
#[test]
fn test_grpc_server_close_waits_for_the_calls() {
    simulate(|runtime| async move {
        let service = Echo::new(&runtime);
        let server = GrpcServer::start(
            &runtime,
            "test",
            "127.0.0.1:0",
            Rc::clone(&service),
            None,
            None,
        )
        .await
        .unwrap();
        let port = server.port();
        let channel = client(port);
        let gated = runtime.spawn({
            let channel = channel.clone();
            async move { call(&channel, GATED, HeaderMap::new(), None, b"").await }
        });
        until(&runtime, || !service.events().is_empty()).await;
        let closed = Rc::new(Cell::new(false));
        let closing = runtime.spawn({
            let closed = Rc::clone(&closed);
            async move {
                server.close().await;
                closed.set(true);
            }
        });
        runtime.sleep(Duration::from_millis(50)).await;
        let refused = unary(&client(port), b"refused").await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable, "{refused}");
        let other = start(&runtime, &format!("127.0.0.1:{port}")).await;
        other.close().await;
        assert!(!closed.get(), "close ended before the call");
        service.open();
        assert_eq!(gated.await, Ok(vec![Bytes::from("opened")]));
        closing.await;
        assert!(closed.get());
    });
}

/// Close ends a connection whose client hasn't sent HTTP/2's preface at once,
/// as grpc-go's `GracefulStop` does, which drains the connections that
/// finished their handshake only: grpc-compio waits a second for it.
#[test]
#[ignore = "grpc-compio#155: a graceful stop waits 1 s for a connection without a preface, fixed in 0.8.3"]
fn test_grpc_server_close_ends_a_connection_without_a_preface() {
    simulate(|runtime| async move {
        let server = start(&runtime, "127.0.0.1:0").await;
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port()));
        let _idle = TcpStream::connect(address).await.unwrap();
        runtime.sleep(Duration::from_millis(10)).await;
        let closing = runtime.now();
        server.close().await;
        let took = runtime.now() - closing;
        assert!(took < Duration::from_millis(100), "{took:?}");
    });
}

/// A server dropped without close stops accepting, and its connections serve
/// their calls until their clients close them.
#[test]
fn test_grpc_server_drop_leaves_the_connections_open() {
    simulate(|runtime| async move {
        let server = start(&runtime, "127.0.0.1:0").await;
        let port = server.port();
        let channel = client(port);
        assert!(unary(&channel, b"before").await.is_ok());
        drop(server);
        // The port is free once the listener, which its task held, is closed
        let mut other = None;
        for _ in 0..10_000 {
            let address = format!("127.0.0.1:{port}");
            let started =
                GrpcServer::start(&runtime, "other", &address, Echo::new(&runtime), None, None);
            if let Ok(started) = started.await {
                other = Some(started);
                break;
            }
            runtime.sleep(Duration::from_millis(1)).await;
        }
        other.expect("the port is free after 10 s").close().await;
        assert_eq!(
            unary(&channel, b"after").await,
            Ok(vec![Bytes::from("after")])
        );
    });
}

/// As grpc-go, a client that calls again while its connection drains, after
/// the server's GOAWAY, dials a new connection for the new call, and the calls
/// of the draining one go on: grpc-compio's client ends them with
/// `Unavailable` ("the connection drained") once the new dial fails.
#[test]
fn test_grpc_server_close_waits_for_the_calls_while_the_client_calls_again() {
    simulate(|runtime| async move {
        let service = Echo::new(&runtime);
        let started = GrpcServer::start(
            &runtime,
            "test",
            "127.0.0.1:0",
            Rc::clone(&service),
            None,
            None,
        );
        let server = started.await.unwrap();
        let channel = client(server.port());
        let gated = runtime.spawn({
            let channel = channel.clone();
            async move { call(&channel, GATED, HeaderMap::new(), None, b"").await }
        });
        until(&runtime, || !service.events().is_empty()).await;
        let closing = runtime.spawn(server.close());
        runtime.sleep(Duration::from_millis(50)).await;
        let refused = unary(&channel, b"refused").await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable, "{refused}");
        service.open();
        assert_eq!(gated.await, Ok(vec![Bytes::from("opened")]));
        closing.await;
    });
}

/// Close ends a connection whose TLS handshake waits for its client.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_grpc_server_close_ends_the_handshakes() {
    run(async {
        let runtime = Runtime::compio();
        let (_dir, server, mut client) =
            tls_server_and_client(&runtime, "listener-tls-close").await;
        let mut tls = tls_client();
        let mut hello = Vec::new();
        tls.write_tls(&mut hello).unwrap();
        client.write_all(hello).await.unwrap();
        let compio::BufResult(read, _) = client.read(Vec::with_capacity(1)).await;
        assert_eq!(read.unwrap(), 1);

        server.close().await;

        read_to_end(&mut client).await;
    });
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_grpc_server_ends_a_connection_whose_handshake_fails() {
    run(async {
        let runtime = Runtime::compio();
        let (_dir, server, mut client) =
            tls_server_and_client(&runtime, "listener-tls-plain").await;

        client
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec())
            .await
            .unwrap();

        read_to_end(&mut client).await;
        server.close().await;
    });
}

/// A record of TLS that doesn't decrypt ends its connection.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_grpc_server_ends_a_connection_whose_records_dont_decrypt() {
    run(async {
        let runtime = Runtime::compio();
        let (_dir, server, mut client) =
            tls_server_and_client(&runtime, "listener-tls-corrupt").await;
        let mut tls = tls_client();
        while tls.is_handshaking() || tls.wants_write() {
            if tls.wants_write() {
                let mut records = Vec::new();
                tls.write_tls(&mut records).unwrap();
                client.write_all(records).await.unwrap();
                continue;
            }
            let compio::BufResult(read, records) = client.read(Vec::with_capacity(4096)).await;
            read.unwrap();
            tls.read_tls(&mut records.as_slice()).unwrap();
            tls.process_new_packets().unwrap();
        }

        let corrupt = vec![0x17, 0x03, 0x03, 0x00, 0x20];
        let corrupt = [corrupt, vec![7; 0x20]].concat();
        client.write_all(corrupt).await.unwrap();

        read_to_end(&mut client).await;
        server.close().await;
    });
}

/// A server whose socket fails for good, as one shut down does on Linux,
/// stops serving and says why, as Go's `Serve` returns the error.
#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(compio_sim, ignore = "sim: the system's sockets, through std")]
fn test_grpc_server_serve_stops_when_its_socket_fails() {
    let lines = logging(|logs| {
        run(async {
            let runtime = Runtime::compio();
            let socket = StdListener::bind("127.0.0.1:0").unwrap();
            let clone = socket.try_clone().unwrap();
            let server =
                GrpcServer::serve(&runtime, "test", socket, Echo::new(&runtime), None, None);
            socket2::SockRef::from(&clone)
                .shutdown(std::net::Shutdown::Read)
                .unwrap();
            let failed = || {
                logs.lines()
                    .iter()
                    .any(|line| line.contains("Grpc server failed"))
            };
            until(&runtime, failed).await;
            server.close().await;
        });
        logs.lines()
    });
    let failed: Vec<_> = lines
        .iter()
        .filter(|line| line.contains("failed"))
        .collect();
    assert_eq!(failed.len(), 1, "{lines:?}");
    assert!(failed[0].starts_with("WARN "), "{lines:?}");
    assert!(failed[0].contains("grpc_server=test"), "{lines:?}");
}

/// A server logs its start and its stop at the info level, as Go's does, and
/// a connection that fails, which ends alone, at the debug level: grpc-go logs
/// it only when asked.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: logs captured on the test's thread")]
fn test_grpc_server_logs_as_go() {
    logging(|logs| {
        let port = run(async {
            let runtime = Runtime::compio();
            let server = start(&runtime, "127.0.0.1:0").await;
            let port = server.port();
            let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream.write_all(b"GET / HTTP/1.1\r\n\r\n").await.0.unwrap();
            let failed = || {
                logs.all_lines()
                    .iter()
                    .any(|line| line.contains("HTTP/2 handshake failed"))
            };
            until(&runtime, failed).await;
            assert!(unary(&client(port), b"hi").await.is_ok());
            server.close().await;
            port
        });
        let module = "oxia_common::rpc::grpc_server::listener";
        let server = format!("grpc_server=test bind_address=127.0.0.1:{port}");
        let lines = logs.all_lines();
        // grpc-compio logs the connection that fails, at the debug level
        let failed = lines
            .iter()
            .filter(|line| line.starts_with("DEBUG ") && line.contains(" grpc_compio::server"))
            .any(|line| line.contains("HTTP/2 handshake failed"));
        assert!(failed, "{lines:?}");
        let own: Vec<_> = lines.iter().filter(|line| line.contains(module)).collect();
        assert_eq!(own.len(), 2, "{lines:?}");
        assert_eq!(
            *own[0],
            format!("INFO {module}: Started Grpc server {server}")
        );
        assert_eq!(
            *own[1],
            format!("INFO {module}: Stopped Grpc server {server}")
        );
    });
}

/// A server of TLS, with a key pair of its own in `dir`, which it reads at
/// each handshake, and a TCP connection to it.
async fn tls_server_and_client(runtime: &Runtime, dir: &str) -> (TempDir, GrpcServer, TcpStream) {
    let dir = TempDir::new(dir);
    let tls = dir.key_pair("server").try_into_server_tls_conf().unwrap();
    let service = Echo::new(runtime);
    let started = GrpcServer::start(runtime, "test", "127.0.0.1:0", service, tls, None);
    let server = started.await.unwrap();
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port()));
    let client = TcpStream::connect(address).await.unwrap();
    (dir, server, client)
}

/// A client of TLS's, which skips the verification of the server.
fn tls_client() -> ClientConnection {
    let options = TlsOptions {
        enabled: Some(true),
        insecure_skip_verify: true,
        ..TlsOptions::default()
    };
    let config = options.try_into_client_tls_conf().unwrap().unwrap().config;
    let name = ServerName::try_from("localhost").unwrap();
    ClientConnection::new(config, name).unwrap()
}

/// Reads `client` until the server ends the connection.
async fn read_to_end(client: &mut TcpStream) {
    loop {
        let compio::BufResult(read, _) = client.read(Vec::with_capacity(4096)).await;
        if !matches!(read, Ok(1..)) {
            break;
        }
    }
}

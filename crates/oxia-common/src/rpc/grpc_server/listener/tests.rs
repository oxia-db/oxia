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

use std::cell::{Cell, RefCell};
use std::error::Error as _;
use std::io::Write;
use std::net::TcpListener as StdListener;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::TcpStream;
use compio_tls::rustls::ClientConnection;
use compio_tls::rustls::pki_types::ServerName;
use h2::client::SendRequest;
use http::{HeaderValue, Request};
use socket2::SockRef;
use tokio::io::DuplexStream;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use super::*;
use crate::rpc::auth::{AuthError, Authenticated, METADATA_AUTHORIZATION_KEY, TOKEN_PREFIX};
use crate::rpc::grpc_server::tests::{Echo, OK, answer, frame, grpc_request};
use crate::rpc::tcp::{TcpIo, TlsIo};
use crate::security::TlsOptions;
use crate::security::tests::TempDir;

/// A call over TCP, whose messages are longer than compio's buffer and than
/// h2's windows, both ways.
#[test]
fn test_grpc_server_start_serves_calls_over_tcp() {
    run(async {
        let runtime = Runtime::compio();
        let server = start(&runtime, "127.0.0.1:0").await;
        let requests = connect(&runtime, server.port()).await;
        let message: Bytes = (0..1 << 20).map(|i: u32| i as u8).collect();
        let answered = call(&requests, unary(), &message).await;
        assert_eq!(answered, (vec![message], OK.to_owned()));
        server.close().await;
    });
}

/// The server takes pings as often as every 5 s, with no call open, as Go's
/// `EnforcementPolicy` does, so Oxia's clients, which ping every 10 s even
/// when idle, keep their connections; a client that pings more often is sent
/// GOAWAY `too_many_pings`.
#[test]
fn test_grpc_server_start_takes_the_pings_of_oxias_clients() {
    run(async {
        let runtime = Runtime::compio();
        let server = start(&runtime, "127.0.0.1:0").await;
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port()));
        let stream = TcpStream::connect(address).await.unwrap();
        let (requests, mut connection) = h2::client::handshake(TcpIo::new(stream)).await.unwrap();
        let mut pings = connection.ping_pong().unwrap();
        let driving = runtime.spawn(connection);

        // Idle, at Go's limit: four pings, as many as make the three strikes
        // after which a stricter server sends GOAWAY
        for ping in 0..4 {
            if ping > 0 {
                runtime
                    .sleep(KEEP_ALIVE_MIN_TIME + Duration::from_millis(100))
                    .await;
            }
            pings.ping(h2::Ping::opaque()).await.unwrap();
        }
        assert_eq!(call(&requests, unary(), b"after").await.1, OK);

        // More often: the server ends the connection after a few strikes
        for _ in 0..10 {
            if pings.ping(h2::Ping::opaque()).await.is_err() {
                break;
            }
        }
        let error = driving.await.unwrap_err();
        assert!(error.is_go_away(), "{error:?}");
        assert_eq!(
            error.reason(),
            Some(h2::Reason::ENHANCE_YOUR_CALM),
            "{error:?}"
        );
        server.close().await;
    });
}

/// A call over TCP has the `:authority` that the client sent, as it sent it:
/// a short name, an IP or another port isn't rewritten, so the public port
/// checks the authority that the client dialed, as grpc-go does.
#[test]
fn test_grpc_server_start_gives_the_authority_as_the_client_sent_it() {
    run(async {
        let runtime = Runtime::compio();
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
        let requests = connect(&runtime, server.port()).await;
        let authorities = [
            "chaos-beta:6648",
            "chaos-beta.oxia-chaos.svc.cluster.local:6648",
            "Chaos-Beta.oxia-chaos.svc.cluster.local:6648",
            "chaos-beta:443",
            "10.244.0.7:6648",
            "[fd00::7]:6648",
        ];
        for authority in authorities {
            let mut request = grpc_request("/test.Echo/Head", &[]);
            *request.uri_mut() = format!("http://{authority}/test.Echo/Head")
                .parse()
                .unwrap();
            assert_eq!(call(&requests, request, b"").await, (vec![], OK.to_owned()));
        }
        let seen: Vec<String> = authorities
            .iter()
            .map(|authority| format!(r#"/test.Echo/Head Some("{authority}") None None"#))
            .collect();
        assert_eq!(service.events(), seen);
        server.close().await;
    });
}

#[test]
fn test_grpc_server_serve_checks_the_token_of_each_call() {
    run(async {
        let runtime = Runtime::compio();
        let service = Echo::new(&runtime);
        let provider: Rc<dyn AuthenticationProvider> = Rc::new(TokenProvider);
        let started = GrpcServer::start(
            &runtime,
            "test",
            "127.0.0.1:0",
            service,
            None,
            Some(provider),
        );
        let server = started.await.unwrap();
        let requests = connect(&runtime, server.port()).await;
        let with_token = |token: &str| {
            let mut request = unary();
            let token = HeaderValue::try_from(format!("{TOKEN_PREFIX}{token}")).unwrap();
            request
                .headers_mut()
                .insert(METADATA_AUTHORIZATION_KEY, token);
            request
        };

        let answered = call(&requests, with_token("good"), b"hello").await;
        assert_eq!(
            answered,
            (vec![Bytes::from_static(b"hello")], OK.to_owned())
        );

        let (messages, status) = call(&requests, unary(), b"hello").await;
        assert!(messages.is_empty());
        let expected = r#"grpc-status="16" grpc-message="unauthenticated: empty token""#;
        assert_eq!(status, expected);

        let (messages, status) = call(&requests, with_token("bad"), b"hello").await;
        assert!(messages.is_empty());
        let expected = r#"grpc-status="16" grpc-message="bad token: unauthenticated""#;
        assert_eq!(status, expected);
        server.close().await;
    });
}

#[test]
fn test_grpc_server_start_serves_calls_over_tls() {
    run(async {
        let runtime = Runtime::compio();
        let dir = TempDir::new("listener-tls");
        let tls = dir.key_pair("server").try_into_server_tls_conf().unwrap();
        let service = Echo::new(&runtime);
        let started = GrpcServer::start(&runtime, "test", "127.0.0.1:0", service, tls, None);
        let server = started.await.unwrap();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port()));
        let stream = TcpStream::connect(address).await.unwrap();
        let options = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let config = options.try_into_client_tls_conf().unwrap().unwrap().config;
        let connector = compio_tls::TlsConnector::from(config);
        let stream = connector.connect("localhost", stream).await.unwrap();
        assert_eq!(stream.negotiated_alpn().as_deref(), Some(&b"h2"[..]));
        let (requests, connection) = h2::client::handshake(TlsIo::new(stream)).await.unwrap();
        runtime
            .spawn(async move {
                let _ = connection.await;
            })
            .detach();

        let answered = call(&requests, unary(), b"hello").await;
        assert_eq!(
            answered,
            (vec![Bytes::from_static(b"hello")], OK.to_owned())
        );
        server.close().await;
    });
}

/// A server binds its address as Go's `net.Listen` does: every wildcard binds
/// IPv6's, which takes IPv4's clients too, and a name its first IPv4 address.
/// No other socket shares its port.
#[test]
fn test_grpc_server_start_binds_as_go() {
    run(async {
        assert!(maps_ipv4(), "the system doesn't map IPv4 into IPv6");
        let runtime = Runtime::compio();
        let wildcard = IpAddr::from(Ipv6Addr::UNSPECIFIED);
        let loopback = IpAddr::from(Ipv4Addr::LOCALHOST);
        for (bind_address, ip) in [
            ("", wildcard),
            (":0", wildcard),
            ("0.0.0.0:0", wildcard),
            ("[::]:0", wildcard),
            ("localhost:0", loopback),
            ("[::ffff:127.0.0.1]:0", loopback),
        ] {
            let server = start(&runtime, bind_address).await;
            assert_eq!(server.address.ip(), ip, "{bind_address}");
            let requests = connect(&runtime, server.port()).await;
            let answered = call(&requests, unary(), b"hi").await;
            assert_eq!(answered.1, OK, "{bind_address}");
            let other = Socket::new(Domain::for_address(server.address), Type::STREAM, None);
            let other = other.unwrap();
            other.set_reuse_port(true).unwrap();
            assert!(
                other.bind(&server.address.into()).is_err(),
                "{bind_address}"
            );
            server.close().await;
        }
    });
}

/// A port that is taken fails the start with the system's error, as in Go.
#[test]
fn test_grpc_server_start_returns_listen_error() {
    run(async {
        let taken = StdListener::bind("127.0.0.1:0").unwrap();
        let address = taken.local_addr().unwrap().to_string();
        let runtime = Runtime::compio();
        let started = GrpcServer::start(
            &runtime,
            "public",
            &address,
            Echo::new(&runtime),
            None,
            None,
        )
        .await;
        let Err(error) = started else {
            panic!("the server started on a port that is taken");
        };
        assert_eq!(error.source.raw_os_error(), Some(libc::EADDRINUSE));
        let expected = format!("failed to start the public gRPC server on {address}: ");
        assert!(error.to_string().starts_with(&expected), "{error}");
        assert!(error.source().is_some());
    });
}

/// An address that isn't one fails the start, with Go's reason.
#[test]
fn test_grpc_server_start_returns_address_error() {
    run(async {
        let runtime = Runtime::compio();
        let started = GrpcServer::start(
            &runtime,
            "public",
            "localhost",
            Echo::new(&runtime),
            None,
            None,
        )
        .await;
        let Err(error) = started else {
            panic!("the server started on an address without a port");
        };
        assert_eq!(error.source.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            "failed to start the public gRPC server on localhost: \
             address localhost: missing port in address"
        );
    });
}

/// The deadline of 292 years, which grpc-go caps the largest `grpc-timeout`
/// at, ends no call early on compio's timers.
#[test]
fn test_grpc_server_start_serves_a_call_of_292_years() {
    run(async {
        let runtime = Runtime::compio();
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
        let requests = connect(&runtime, server.port()).await;
        let gated = runtime.spawn({
            let requests = requests.clone();
            let request = grpc_request("/test.Echo/Gated", &[("grpc-timeout", "99999999H")]);
            async move { call(&requests, request, b"").await }
        });
        runtime.sleep(Duration::from_millis(20)).await;
        service.open();
        let answered = gated.await;
        assert_eq!(answered, (vec![Bytes::from("opened")], OK.to_owned()));
        server.close().await;
    });
}

/// The servers of the cores that accept on one port each serve the calls of
/// the connections that their socket accepts, and once they are closed, the
/// port is free.
#[test]
fn test_grpc_server_serve_serves_calls_on_a_socket_of_bind() {
    run(async {
        let runtime = Runtime::compio();
        let sockets = bind("test", "127.0.0.1:0", cores(2)).await.unwrap();
        let serve =
            |socket| GrpcServer::serve(&runtime, "test", socket, Echo::new(&runtime), None, None);
        let servers: Vec<_> = sockets.into_iter().map(serve).collect();
        let port = servers[0].port();
        assert_eq!(servers[1].port(), port);
        for message in [&b"first"[..], b"second", b"third"] {
            let requests = connect(&runtime, port).await;
            let answered = call(&requests, unary(), message).await;
            assert_eq!(
                answered,
                (vec![Bytes::copy_from_slice(message)], OK.to_owned())
            );
        }
        for server in servers {
            server.close().await;
        }
        assert!(StdListener::bind(("127.0.0.1", port)).is_ok());
    });
}

/// A server closed before its task first runs closes, as in Go.
#[test]
fn test_grpc_server_close_before_serve_starts() {
    run(async {
        let runtime = Runtime::compio();
        for _ in 0..100 {
            start(&runtime, "localhost:0").await.close().await;
        }
    });
}

/// The port is free once a server is closed, as in Go: whether the server
/// closes before its task runs, or while an accept waits.
#[test]
fn test_grpc_server_close_releases_port() {
    run(async {
        let runtime = Runtime::compio();
        for accepting in [false, true] {
            for _ in 0..100 {
                let server = start(&runtime, "127.0.0.1:0").await;
                if accepting {
                    runtime.sleep(Duration::from_millis(1)).await;
                }
                let port = server.port();
                server.close().await;
                if let Err(error) = StdListener::bind(("127.0.0.1", port)) {
                    panic!("port {port} is bound after close, accepting {accepting}: {error}");
                }
            }
        }
    });
}

/// Close stops accepting at once, and waits for the calls open then, whose
/// clients are told to open no more.
#[test]
fn test_grpc_server_close_waits_for_the_calls() {
    run(async {
        let runtime = Runtime::compio();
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
        let requests = connect(&runtime, port).await;
        let gated = runtime.spawn({
            let requests = requests.clone();
            async move { call(&requests, grpc_request("/test.Echo/Gated", &[]), b"").await }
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
        let refused = async {
            let mut requests = requests.clone().ready().await?;
            requests.send_request(unary(), true)
        };
        assert!(refused.await.is_err());
        // Free for a new server, as with Go's SO_REUSEADDR, while the call runs
        assert!(StdListener::bind(("127.0.0.1", port)).is_ok());
        assert!(!closed.get(), "close ended before the call");
        service.open();
        let answered = gated.await;
        assert_eq!(answered, (vec![Bytes::from("opened")], OK.to_owned()));
        closing.await;
        assert!(closed.get());
    });
}

/// Close ends a connection whose TLS handshake waits for its client.
#[test]
fn test_grpc_server_close_ends_the_handshakes() {
    run(async {
        let runtime = Runtime::compio();
        let dir = TempDir::new("listener-tls-close");
        let tls = dir.key_pair("server").try_into_server_tls_conf().unwrap();
        let service = Echo::new(&runtime);
        let started = GrpcServer::start(&runtime, "test", "127.0.0.1:0", service, tls, None);
        let server = started.await.unwrap();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port()));
        let mut client = TcpStream::connect(address).await.unwrap();
        let options = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let config = options.try_into_client_tls_conf().unwrap().unwrap().config;
        let name = ServerName::try_from("localhost").unwrap();
        let mut tls = ClientConnection::new(config, name).unwrap();
        let mut hello = Vec::new();
        tls.write_tls(&mut hello).unwrap();
        client.write_all(hello).await.unwrap();
        let compio::BufResult(read, _) = client.read(Vec::with_capacity(1)).await;
        assert_eq!(read.unwrap(), 1);

        server.close().await;

        loop {
            let compio::BufResult(read, _) = client.read(Vec::with_capacity(4096)).await;
            if read.unwrap() == 0 {
                break;
            }
        }
    });
}

#[test]
fn test_grpc_server_ends_a_connection_whose_handshake_fails() {
    run(async {
        let runtime = Runtime::compio();
        let dir = TempDir::new("listener-tls-plain");
        let tls = dir.key_pair("server").try_into_server_tls_conf().unwrap();
        let service = Echo::new(&runtime);
        let started = GrpcServer::start(&runtime, "test", "127.0.0.1:0", service, tls, None);
        let server = started.await.unwrap();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port()));
        let mut client = TcpStream::connect(address).await.unwrap();

        client
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec())
            .await
            .unwrap();

        loop {
            let compio::BufResult(read, _) = client.read(Vec::with_capacity(4096)).await;
            if !matches!(read, Ok(1..)) {
                break;
            }
        }
        server.close().await;
    });
}

/// A record of TLS that doesn't decrypt ends its connection.
#[test]
fn test_grpc_server_ends_a_connection_whose_records_dont_decrypt() {
    run(async {
        let runtime = Runtime::compio();
        let dir = TempDir::new("listener-tls-corrupt");
        let tls = dir.key_pair("server").try_into_server_tls_conf().unwrap();
        let service = Echo::new(&runtime);
        let started = GrpcServer::start(&runtime, "test", "127.0.0.1:0", service, tls, None);
        let server = started.await.unwrap();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port()));
        let mut client = TcpStream::connect(address).await.unwrap();
        let options = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let config = options.try_into_client_tls_conf().unwrap().unwrap().config;
        let name = ServerName::try_from("localhost").unwrap();
        let mut tls = ClientConnection::new(config, name).unwrap();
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

        loop {
            let compio::BufResult(read, _) = client.read(Vec::with_capacity(4096)).await;
            if !matches!(read, Ok(1..)) {
                break;
            }
        }
        server.close().await;
    });
}

/// A server dropped without close stops accepting, and its connections serve
/// their calls until their clients close them.
#[test]
fn test_grpc_server_drop_leaves_the_connections_open() {
    run(async {
        let runtime = Runtime::compio();
        let server = start(&runtime, "127.0.0.1:0").await;
        let port = server.port();
        let requests = connect(&runtime, port).await;
        assert_eq!(call(&requests, unary(), b"before").await.1, OK);
        drop(server);
        until(&runtime, || StdListener::bind(("127.0.0.1", port)).is_ok()).await;
        let answered = call(&requests, unary(), b"after").await;
        assert_eq!(answered, (vec![Bytes::from("after")], OK.to_owned()));
    });
}

/// A server on a listener of its own serves the calls of the connections it
/// hands over, in a simulation, and closes the listener when it closes.
#[test]
fn test_grpc_server_serve_on_serves_calls_on_its_listener() {
    let simulation = oxia_runtime::Simulation::new(1);
    let runtime = simulation.runtime();
    simulation.block_on(async {
        let (listener, connections) = MemoryListener::new();
        let closed = Rc::clone(&listener.closed);
        let server = GrpcServer::serve_on(&runtime, "test", listener, Echo::new(&runtime));
        assert_eq!(server.port(), 6649);
        let (client, served) = tokio::io::duplex(1 << 16);
        let peer = SocketAddr::from((Ipv4Addr::new(10, 0, 0, 2), 40000));
        connections.send(Ok((served, peer))).unwrap();
        let (requests, connection) = h2::client::handshake(client).await.unwrap();
        runtime
            .spawn(async move {
                let _ = connection.await;
            })
            .detach();
        let answered = call(&requests, unary(), b"in memory").await;
        assert_eq!(answered, (vec![Bytes::from("in memory")], OK.to_owned()));
        assert!(!closed.get());
        server.close().await;
        assert!(closed.get());
    });
}

/// A server whose socket fails for good, as one shut down does on Linux,
/// stops serving and says why, as Go's `Serve` returns the error.
#[cfg(target_os = "linux")]
#[test]
fn test_grpc_server_serve_stops_when_its_socket_fails() {
    let lines = logging(|logs| {
        run(async {
            let runtime = Runtime::compio();
            let socket = StdListener::bind("127.0.0.1:0").unwrap();
            let clone = socket.try_clone().unwrap();
            let server =
                GrpcServer::serve(&runtime, "test", socket, Echo::new(&runtime), None, None);
            SockRef::from(&clone)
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

/// On a listener of its own, an accept that fails for a while is retried
/// after a backoff, as grpc-go's `Serve` does, and a close during the backoff
/// stops it at once; any other error stops the server, which closes its
/// listener.
#[test]
fn test_grpc_server_serve_on_retries_temporary_errors_only() {
    let module = "oxia_common::rpc::grpc_server::listener";
    let server = "grpc_server=test bind_address=10.0.0.1:6649";
    let temporary = || Err(io::Error::from_raw_os_error(libc::EMFILE));
    let retried = logging(|logs| {
        let simulation = oxia_runtime::Simulation::new(1);
        let runtime = simulation.runtime();
        simulation.block_on(async {
            let (listener, connections) = MemoryListener::new();
            let closed = Rc::clone(&listener.closed);
            let served = GrpcServer::serve_on(&runtime, "test", listener, Echo::new(&runtime));
            // Retried after 5 ms, then 10 ms, as the errors go on
            connections.send(temporary()).unwrap();
            connections.send(temporary()).unwrap();
            runtime.sleep(Duration::from_millis(6)).await;
            // Closed in the 10 ms of the second backoff: it doesn't wait for them
            let closing = runtime.now();
            served.close().await;
            assert_eq!(runtime.now(), closing);
            assert!(closed.get());
        });
        logs.lines()
    });
    assert_eq!(retried.len(), 4, "{retried:?}");
    let error = io::Error::from_raw_os_error(libc::EMFILE);
    for (line, delay) in [(1, "5ms"), (2, "10ms")] {
        assert_eq!(
            retried[line],
            format!("DEBUG {module}: Accept failed, retrying {server} error={error} delay={delay}")
        );
    }

    let failed = logging(|logs| {
        let simulation = oxia_runtime::Simulation::new(1);
        let runtime = simulation.runtime();
        simulation.block_on(async {
            let (listener, connections) = MemoryListener::new();
            let closed = Rc::clone(&listener.closed);
            let served = GrpcServer::serve_on(&runtime, "test", listener, Echo::new(&runtime));
            connections.send(Err(io::Error::other("broken"))).unwrap();
            runtime.sleep(Duration::from_millis(1)).await;
            // Stopped serving, on its own
            assert!(closed.get());
            served.close().await;
        });
        logs.lines()
    });
    assert_eq!(failed.len(), 3, "{failed:?}");
    assert_eq!(
        failed[1],
        format!("ERROR {module}: Failed to serve {server} error=broken")
    );
}

/// A server logs its start and its stop at the info level, as Go's does, and
/// a connection that fails, which ends alone, at the debug level: grpc-go logs
/// it only when asked.
#[test]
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
            let requests = connect(&runtime, port).await;
            assert_eq!(call(&requests, unary(), b"hi").await.1, OK);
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

/// An accept that fails for want of a descriptor is retried as grpc-go does,
/// and close stops the retries. It runs in a process of its own, whose limit
/// of files it lowers, and on Linux only: Linux keeps the connection queued
/// for the next accept, where macOS drops it.
#[cfg(target_os = "linux")]
#[test]
fn test_grpc_server_serve_retries_temporary_errors() {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return retries_temporary_errors();
    }
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::test_grpc_server_serve_retries_temporary_errors");
    let _ports = PORTS.lock().unwrap_or_else(PoisonError::into_inner);
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}

/// The body of `test_grpc_server_serve_retries_temporary_errors`, in its
/// process of its own.
#[cfg(target_os = "linux")]
fn retries_temporary_errors() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

    let limit = getrlimit(Resource::Nofile);
    let lowered = Rlimit {
        current: Some(256),
        maximum: limit.maximum,
    };
    setrlimit(Resource::Nofile, lowered).unwrap();
    logging(|logs| {
        run(async {
            let runtime = Runtime::compio();
            let server = start(&runtime, "127.0.0.1:0").await;
            let address = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port()));

            // Every descriptor taken but a client's, whose connection waits
            let mut files = exhaust();
            files.pop();
            let connected = std::time::Instant::now();
            let stream = TcpStream::connect(address).await.unwrap();
            // grpc-compio backs off as grpc-go does, but doesn't log the delays
            retries(&runtime, logs, 3).await;
            assert!(connected.elapsed() >= Duration::from_millis(15));

            // Descriptors again: the connection is accepted, and served
            files.truncate(files.len() - 4);
            let requests = handshake(&runtime, stream).await;
            let answered = call(&requests, unary(), b"accepted").await;
            assert_eq!(answered, (vec![Bytes::from("accepted")], OK.to_owned()));

            // The next accept that fails waits 5 ms again
            let before = logs.retries().len();
            files.extend(exhaust());
            files.pop();
            let _stream = TcpStream::connect(address).await.unwrap();
            retries(&runtime, logs, before + 8).await;

            // Close while the server waits to retry: it doesn't wait
            let closing = std::time::Instant::now();
            server.close().await;
            assert!(closing.elapsed() < Duration::from_millis(320));
            drop(files);
            assert!(StdListener::bind(address).is_ok());
        });
    });
}

/// Opens files until the process may open no more.
#[cfg(target_os = "linux")]
fn exhaust() -> Vec<std::fs::File> {
    let mut files = Vec::new();
    loop {
        match std::fs::File::open("/dev/null") {
            Ok(file) => files.push(file),
            Err(error) => {
                assert_eq!(error.raw_os_error(), Some(libc::EMFILE));
                return files;
            }
        }
    }
}

/// The delays of the retries of accepts that the server logged, once there
/// are `count`.
#[cfg(target_os = "linux")]
async fn retries(runtime: &Runtime, logs: &Logs, count: usize) -> Vec<String> {
    for _ in 0..10_000 {
        let delays = logs.retries();
        if delays.len() >= count {
            return delays;
        }
        runtime.sleep(Duration::from_millis(1)).await;
    }
    panic!("fewer than {count} retries after 10 s: {:?}", logs.lines());
}

/// The backlog is the system's largest, as in Go: the connections wait in it
/// while the server doesn't accept, up to `somaxconn`. On Linux only, whose
/// `somaxconn` is 4096 by default, where macOS's is 128.
#[cfg(target_os = "linux")]
#[test]
fn test_grpc_server_start_listens_with_the_largest_backlog() {
    let somaxconn = std::fs::read_to_string("/proc/sys/net/core/somaxconn").unwrap();
    let count = somaxconn.trim().parse::<usize>().unwrap().min(200);
    run(async {
        let runtime = Runtime::compio();
        let server = start(&runtime, "127.0.0.1:0").await;
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port()));
        // The clients connect while this thread, which accepts, waits for
        // them: a connection that the backlog doesn't hold isn't answered
        let clients = std::thread::spawn(move || {
            let timeout = Duration::from_secs(1);
            let connect = |_| std::net::TcpStream::connect_timeout(&address, timeout);
            (0..count).map(connect).collect::<io::Result<Vec<_>>>()
        });
        let clients = clients.join().unwrap();
        server.close().await;
        assert_eq!(clients.unwrap().len(), count);
    });
}

/// The servers of the cores get a socket each, which listens on one port: the
/// one that the system picks for port 0, on the wildcard too, where each takes
/// IPv4's clients. The port is taken for another socket.
#[test]
fn test_bind_binds_one_port_for_each_server() {
    run(async {
        for (bind_address, only_v6) in [
            ("127.0.0.1:0", None),
            (":0", Some(false)),
            ("[::]:0", Some(false)),
        ] {
            let sockets = bind("test", bind_address, cores(3)).await.unwrap();
            let ports: Vec<_> = sockets.iter().map(port_of).collect();
            assert_eq!(ports, [ports[0]; 3], "{bind_address}");
            assert_ne!(ports[0], 0, "{bind_address}");
            let only_v6s: Vec<_> = sockets
                .iter()
                .map(|socket| SockRef::from(socket).only_v6().ok())
                .collect();
            assert_eq!(only_v6s, [only_v6; 3], "{bind_address}");
            let error = StdListener::bind(sockets[0].local_addr().unwrap()).unwrap_err();
            assert_eq!(
                error.raw_os_error(),
                Some(libc::EADDRINUSE),
                "{bind_address}"
            );
            assert_eq!(accepted(&sockets, ports[0]).iter().sum::<usize>(), CLIENTS);
        }
    });
}

/// A port that a socket has fails the bind, with the system's error, as in
/// Go: whether the socket shares its port or not.
#[test]
fn test_bind_returns_listen_error() {
    run(async {
        let taken = StdListener::bind("127.0.0.1:0").unwrap();
        let address = taken.local_addr().unwrap().to_string();
        let other = bind("other", "127.0.0.1:0", cores(2)).await.unwrap();
        let shared = format!("127.0.0.1:{}", port_of(&other[0]));
        for (address, count) in [(&address, 1), (&address, 2), (&shared, 1), (&shared, 2)] {
            let error = bind("public", address, cores(count)).await.unwrap_err();
            assert_eq!(error.source.raw_os_error(), Some(libc::EADDRINUSE));
            let expected = format!("failed to start the public gRPC server on {address}: ");
            assert!(error.to_string().starts_with(&expected), "{error}");
        }
    });
}

/// Once bound, the port of several servers takes another socket that shares
/// ports, as theirs do, where the port of one server refuses it, as Go's.
#[test]
fn test_bind_shares_the_port_of_several_servers_only() {
    run(async {
        for (count, shared) in [(1, false), (2, true)] {
            let sockets = bind("test", "127.0.0.1:0", cores(count)).await.unwrap();
            let other = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
            other.set_reuse_port(true).unwrap();
            let bound = other.bind(&sockets[0].local_addr().unwrap().into());
            assert_eq!(bound.is_ok(), shared, "{count}");
        }
    });
}

/// Linux deals the connections of a port out among the sockets of its
/// servers, where macOS gives them all to one.
#[cfg(target_os = "linux")]
#[test]
fn test_bind_shares_the_connections_of_the_port() {
    run(async {
        for bind_address in ["127.0.0.1:0", "[::]:0"] {
            let sockets = bind("test", bind_address, cores(2)).await.unwrap();
            let accepted = accepted(&sockets, port_of(&sockets[0]));
            let all = accepted.iter().all(|&count| count > 0);
            assert!(all, "{bind_address}: {accepted:?}");
        }
    });
}

/// The delays of grpc-go after the accepts that fail: from 5 ms, twice as
/// long each time, up to a second, and none after an error that isn't
/// temporary.
#[test]
fn test_backoff_after() {
    let mut backoff = Backoff::default();
    let emfile = io::Error::from_raw_os_error(libc::EMFILE);
    let delays: Vec<u128> = (0..10)
        .map(|_| backoff.after(&emfile).unwrap().as_millis())
        .collect();
    assert_eq!(delays, [5, 10, 20, 40, 80, 160, 320, 640, 1000, 1000]);
    backoff.reset();
    assert_eq!(backoff.after(&emfile), Some(FIRST_DELAY));
    let einval = io::Error::from_raw_os_error(libc::EINVAL);
    assert_eq!(backoff.after(&einval), None);
}

/// The errors of an accept that Go and grpc-go retry.
#[test]
fn test_is_temporary() {
    for errno in [
        libc::EINTR,
        libc::EAGAIN,
        libc::EWOULDBLOCK,
        libc::ECONNABORTED,
        libc::ECONNRESET,
        libc::EMFILE,
        libc::ENFILE,
        libc::ETIMEDOUT,
    ] {
        assert!(
            is_temporary(&io::Error::from_raw_os_error(errno)),
            "{errno}"
        );
    }
    for errno in [
        libc::EINVAL,
        libc::EBADF,
        libc::ENOBUFS,
        libc::ENOMEM,
        libc::EPROTO,
    ] {
        assert!(
            !is_temporary(&io::Error::from_raw_os_error(errno)),
            "{errno}"
        );
    }
    assert!(!is_temporary(&io::Error::other("not the system's")));
}

/// Addresses split as Go's `SplitHostPort` splits them, with Go's reasons.
#[test]
fn test_split_host_port() {
    for (address, split) in [
        ("", ("", 0)),
        (":6648", ("", 6648)),
        ("127.0.0.1:6648", ("127.0.0.1", 6648)),
        ("localhost:0", ("localhost", 0)),
        ("host:", ("host", 0)),
        ("host:06648", ("host", 6648)),
        ("[::1]:6648", ("::1", 6648)),
        ("[::]:", ("::", 0)),
        ("[fe80::1%eth0]:1", ("fe80::1%eth0", 1)),
    ] {
        assert_eq!(split_host_port(address).unwrap(), split, "{address}");
    }
    for (address, why) in [
        ("host", "address host: missing port in address"),
        ("[::1]", "address [::1]: missing port in address"),
        ("[::1]x:80", "address [::1]x:80: missing port in address"),
        (
            "[::1]:80:90",
            "address [::1]:80:90: too many colons in address",
        ),
        ("::1:80", "address ::1:80: too many colons in address"),
        ("[::1:80", "address [::1:80: missing ']' in address"),
        ("a[b:80", "address a[b:80: unexpected '[' in address"),
        ("[a[]:80", "address [a[]:80: unexpected '[' in address"),
        ("a]b:80", "address a]b:80: unexpected ']' in address"),
        ("[a]:8]0", "address [a]:8]0: unexpected ']' in address"),
        ("host:65536", "address 65536: invalid port"),
        ("host:-1", "address -1: invalid port"),
        // Go takes these two, as port 80
        ("host:+80", "address +80: invalid port"),
        ("host:http", "address http: invalid port"),
    ] {
        let error = split_host_port(address).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{address}");
        assert_eq!(error.to_string(), why, "{address}");
    }
}

/// A name binds its first IPv4 address, else its first one, as in Go.
#[test]
fn test_preferred() {
    let ip = |text: &str| text.parse::<IpAddr>().unwrap();
    assert_eq!(preferred(&[]), None);
    assert_eq!(
        preferred(&[ip("::1"), ip("127.0.0.1")]),
        Some(ip("127.0.0.1"))
    );
    assert_eq!(preferred(&[ip("::1"), ip("::2")]), Some(ip("::1")));
    let mapped = [ip("::1"), ip("::ffff:10.0.0.1"), ip("127.0.0.1")];
    assert_eq!(preferred(&mapped), Some(ip("::ffff:10.0.0.1")));
}

/// The address and the family that a listener binds, as Go decides them.
#[test]
fn test_socket_address() {
    let ip = |text: &str| Some(text.parse::<IpAddr>().unwrap());
    let address = |text: &str| text.parse::<SocketAddr>().unwrap();
    for (bound, maps_ipv4, expected) in [
        (None, true, (address("[::]:80"), true)),
        (None, false, (address("0.0.0.0:80"), false)),
        (ip("0.0.0.0"), true, (address("[::]:80"), true)),
        (ip("0.0.0.0"), false, (address("0.0.0.0:80"), false)),
        (ip("::"), true, (address("[::]:80"), true)),
        // Go binds IPv4's wildcard for IPv6's
        (ip("::"), false, (address("0.0.0.0:80"), false)),
        (ip("::ffff:0.0.0.0"), true, (address("[::]:80"), true)),
        (ip("::ffff:0.0.0.0"), false, (address("0.0.0.0:80"), false)),
        (ip("127.0.0.1"), true, (address("127.0.0.1:80"), false)),
        (ip("::1"), true, (address("[::1]:80"), false)),
        (
            ip("::ffff:127.0.0.1"),
            true,
            (address("127.0.0.1:80"), false),
        ),
    ] {
        let decided = socket_address(bound, 80, maps_ipv4);
        assert_eq!(decided, expected, "{bound:?} {maps_ipv4}");
    }
}

/// Waits until `done`, for 10 s at most.
async fn until(runtime: &Runtime, mut done: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if done() {
            return;
        }
        runtime.sleep(Duration::from_millis(1)).await;
    }
    panic!("not done after 10 s");
}

/// Runs `future` on a runtime of compio's, alone among the tests that bind
/// ports: in Go's order, which runs a package's tests one at a time, so that a
/// port that a test frees stays free until it checks it.
fn run<F: Future>(future: F) -> F::Output {
    let _ports = PORTS.lock().unwrap_or_else(PoisonError::into_inner);
    compio::runtime::Runtime::new().unwrap().block_on(future)
}

/// Held by each test that binds ports, while it runs.
static PORTS: Mutex<()> = Mutex::new(());

/// The number of servers, or of cores, `n`.
fn cores(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

/// The port that `socket` listens on.
fn port_of(socket: &StdListener) -> u16 {
    socket.local_addr().unwrap().port()
}

/// The clients that [`accepted`] connects.
const CLIENTS: usize = 64;

/// How many of [`CLIENTS`] clients, each of which connects to `port` of
/// 127.0.0.1, each of `sockets` accepts, once all are accepted. Each socket
/// listens.
fn accepted(sockets: &[StdListener], port: u16) -> Vec<usize> {
    let connect = |_| std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    let _clients: Vec<_> = (0..CLIENTS).map(connect).collect();
    let mut accepted = vec![0; sockets.len()];
    for _ in 0..10_000 {
        for (socket, count) in sockets.iter().zip(&mut accepted) {
            socket.set_nonblocking(true).unwrap();
            let error = loop {
                match socket.accept() {
                    Ok(_) => *count += 1,
                    Err(error) => break error,
                }
            };
            assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        }
        if accepted.iter().sum::<usize>() == CLIENTS {
            return accepted;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    panic!("{accepted:?} of {CLIENTS} connections accepted after 10 s");
}

/// A server of `Echo` on `bind_address`.
async fn start(runtime: &Runtime, bind_address: &str) -> GrpcServer {
    let service = Echo::new(runtime);
    let started = GrpcServer::start(runtime, "test", bind_address, service, None, None).await;
    started.unwrap()
}

/// A client of h2's on a TCP connection to the server on `port` of
/// 127.0.0.1.
async fn connect(runtime: &Runtime, port: u16) -> SendRequest<Bytes> {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    handshake(runtime, TcpStream::connect(address).await.unwrap()).await
}

/// A client of h2's on `stream`.
async fn handshake(runtime: &Runtime, stream: TcpStream) -> SendRequest<Bytes> {
    let io = TcpIo::new(stream);
    let (requests, connection) = h2::client::handshake(io).await.unwrap();
    runtime
        .spawn(async move {
            let _ = connection.await;
        })
        .detach();
    requests
}

/// A request of `/test.Echo/Unary`.
fn unary() -> Request<()> {
    grpc_request("/test.Echo/Unary", &[])
}

/// Sends `request` with `message`, and returns the messages of the answer,
/// and its status.
async fn call(
    requests: &SendRequest<Bytes>,
    request: Request<()>,
    message: &[u8],
) -> (Vec<Bytes>, String) {
    let mut requests = requests.clone().ready().await.unwrap();
    let (response, mut send) = requests.send_request(request, false).unwrap();
    let len = u32::try_from(message.len()).unwrap();
    let data = Bytes::from(frame(0, len, message));
    send.send_data(data, true).unwrap();
    answer(response).await
}

/// Runs `run` with the logs, from the debug level, going to the `Logs` that it
/// takes, without their time.
fn logging<T>(run: impl FnOnce(&Logs) -> T) -> T {
    // As in test_db_process_write_logs_operations_at_debug_level: with a
    // second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .without_time()
        .with_ansi(false)
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, || run(&logs))
}

/// The logs that a subscriber writes.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    /// The lines that this module logged, so far.
    fn lines(&self) -> Vec<String> {
        let lines = self.all_lines().into_iter();
        lines
            .filter(|line| line.contains(" oxia_common::rpc::grpc_server::listener"))
            .collect()
    }

    /// The lines logged so far, by any module.
    fn all_lines(&self) -> Vec<String> {
        let text = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
        text.lines()
            .map(|line| line.trim_start().to_owned())
            .collect()
    }

    /// The retries of accepts that grpc-compio logged, so far: it logs no delay.
    #[cfg(target_os = "linux")]
    fn retries(&self) -> Vec<String> {
        let lines = self.all_lines().into_iter();
        lines
            .filter(|line| line.contains("accept failed, retrying"))
            .collect()
    }
}

impl Write for Logs {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct TokenProvider;

impl AuthenticationProvider for TokenProvider {
    fn authenticate<'a>(&'a self, _: &'a Runtime, token: &'a str) -> Authenticated<'a> {
        Box::pin(async move {
            match token {
                "good" => Ok("user".to_owned()),
                _ => Err(AuthError::Unauthenticated(
                    "bad token: unauthenticated".to_owned(),
                )),
            }
        })
    }
}

/// What an accept of a [`MemoryListener`] gives.
type Accepted = io::Result<(DuplexStream, SocketAddr)>;

/// A listener of connections in memory, which the test hands over through
/// its sender, with the errors of its accepts, on port 6649 of 10.0.0.1.
struct MemoryListener {
    connections: RefCell<UnboundedReceiver<Accepted>>,
    closed: Rc<Cell<bool>>,
}

impl MemoryListener {
    fn new() -> (MemoryListener, UnboundedSender<Accepted>) {
        let (sender, connections) = unbounded_channel();
        let listener = MemoryListener {
            connections: RefCell::new(connections),
            closed: Rc::default(),
        };
        (listener, sender)
    }
}

impl Listener for MemoryListener {
    type Stream = DuplexStream;

    fn local_addr(&self) -> SocketAddr {
        SocketAddr::from((Ipv4Addr::new(10, 0, 0, 1), 6649))
    }

    async fn accept(&self) -> io::Result<(DuplexStream, SocketAddr)> {
        let next = poll_fn(|cx| self.connections.borrow_mut().poll_recv(cx)).await;
        next.unwrap_or_else(|| Err(io::Error::other("no more connections")))
    }

    async fn close(self) {
        self.closed.set(true);
    }
}

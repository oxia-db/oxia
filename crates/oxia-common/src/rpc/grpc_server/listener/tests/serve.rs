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

use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::TcpStream;
use http::uri::Authority;
use http::{HeaderMap, HeaderValue};

use super::fixtures::*;
use crate::rpc::auth::{AuthenticationProvider, METADATA_AUTHORIZATION_KEY, TOKEN_PREFIX};
use crate::rpc::connection::Connection;
use crate::rpc::grpc::{Code, Status};
use crate::rpc::grpc_server::GrpcServer;
use crate::rpc::grpc_server::listener::bind;
use crate::rpc::grpc_server::listener::server::KEEP_ALIVE_MIN_TIME;
use crate::security::TlsOptions;
use crate::security::tests::TempDir;

/// A call over TCP, whose messages are longer than compio's buffer and than
/// h2's windows, both ways.
#[test]
fn test_grpc_server_start_serves_calls_over_tcp() {
    simulate(|runtime| async move {
        let server = start(&runtime, "127.0.0.1:0").await;
        let channel = client(server.port());
        let message: Bytes = (0..1 << 20).map(|i: u32| i as u8).collect();
        assert_eq!(unary(&channel, &message).await, Ok(vec![message]));
        server.close().await;
    });
}

/// The server takes pings as often as every 5 s, with no call open, as Go's
/// `EnforcementPolicy` does, so Oxia's clients, which ping every 10 s even
/// when idle, keep their connections; a client that pings more often loses
/// its connection, which the server ends with GOAWAY `too_many_pings`.
#[test]
fn test_grpc_server_start_takes_the_pings_of_oxias_clients() {
    simulate(|runtime| async move {
        let server = start(&runtime, "127.0.0.1:0").await;
        let pinging = |interval| {
            endpoint(server.port())
                .http2_keep_alive_interval(interval)
                .keep_alive_while_idle(true)
                .connect_lazy()
        };

        // Idle, at Go's limit: as many pings as make the three strikes after
        // which a stricter server sends GOAWAY
        let at_the_limit = pinging(KEEP_ALIVE_MIN_TIME + Duration::from_millis(100));
        assert!(unary(&at_the_limit, b"before").await.is_ok());
        runtime.sleep(KEEP_ALIVE_MIN_TIME * 4).await;
        assert_eq!(
            unary(&at_the_limit, b"after").await,
            Ok(vec![Bytes::from("after")])
        );

        // More often: the server ends the connection after a few strikes,
        // with the call that it carries
        let too_often = pinging(Duration::from_millis(100));
        let hung = call(&too_often, HANG, HeaderMap::new(), None, b"");
        let status = runtime.timeout(Duration::from_secs(60), hung).await;
        let status = status
            .expect("the server keeps the connection")
            .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status}");
        server.close().await;
    });
}

/// A call over TCP has the `:authority` that the client sent, as it sent it:
/// a short name, an IP or another port isn't rewritten, so the public port
/// checks the authority that the client dialed, as grpc-go does. A request
/// without one, as a proxy of HTTP/1.1 forwards it, has its `host`.
#[test]
fn test_grpc_server_start_gives_the_authority_as_the_client_sent_it() {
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
        let authorities = [
            "chaos-beta:6648",
            "chaos-beta.oxia-chaos.svc.cluster.local:6648",
            "Chaos-Beta.oxia-chaos.svc.cluster.local:6648",
            "chaos-beta:443",
            "10.244.0.7:6648",
            "[fd00::7]:6648",
        ];
        let mut seen = Vec::new();
        for authority in authorities {
            let channel = endpoint(server.port())
                .authority(Authority::from_static(authority))
                .connect_lazy();
            let mut metadata = HeaderMap::new();
            metadata.insert("x-test", HeaderValue::from_static("v"));
            let timeout = Some(Duration::from_secs(10));
            let answered = call(&channel, HEAD, metadata, timeout, b"").await;
            assert_eq!(answered, Ok(vec![]));
            seen.extend([
                format!(r#"Some("{authority}") Some("v") Some(true)"#),
                "Some(127.0.0.1)".to_owned(),
                r#"taken Some("v"), 0 left"#.to_owned(),
            ]);
        }
        for host in [&b"h:1"[..], b"h\xff:1"] {
            let address = format!("127.0.0.1:{}", server.port());
            let mut stream = TcpStream::connect(&address).await.unwrap();
            stream.write_all(forwarded_request(host)).await.0.unwrap();
            let events = service.events().len();
            until(&runtime, || service.events().len() == events + 3).await;
            let compio::BufResult(read, _) = stream.read(Vec::with_capacity(1)).await;
            read.unwrap();
        }
        seen.extend(
            [r#"Some("h:1") None None"#, "None None None"]
                .into_iter()
                .flat_map(|head| [head, "Some(127.0.0.1)", "taken None, 0 left"])
                .map(str::to_owned),
        );
        assert_eq!(service.events(), seen);
        server.close().await;
    });
}

#[test]
fn test_grpc_server_serve_checks_the_token_of_each_call() {
    simulate(|runtime| async move {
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
        let channel = client(server.port());
        let with_token = |token: &str| {
            let mut metadata = HeaderMap::new();
            let token = HeaderValue::try_from(format!("{TOKEN_PREFIX}{token}")).unwrap();
            metadata.insert(METADATA_AUTHORIZATION_KEY, token);
            metadata
        };

        let answered = call(&channel, UNARY, with_token("good"), None, b"hello").await;
        assert_eq!(answered, Ok(vec![Bytes::from_static(b"hello")]));

        let refused = unary(&channel, b"hello").await;
        let expected = Status::new(Code::Unauthenticated, "unauthenticated: empty token");
        assert_eq!(refused, Err(expected));

        let refused = call(&channel, UNARY, with_token("bad"), None, b"hello").await;
        let expected = Status::new(Code::Unauthenticated, "bad token: unauthenticated");
        assert_eq!(refused, Err(expected));
        server.close().await;
    });
}

/// The server's key pair is read from files, on the real disk, at each
/// handshake, as Go does, which compio-sim doesn't simulate.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: key pairs read from the real disk")]
fn test_grpc_server_start_serves_calls_over_tls() {
    simulate(|runtime| async move {
        let dir = TempDir::new("listener-tls");
        let tls = dir.key_pair("server").try_into_server_tls_conf().unwrap();
        let service = Echo::new(&runtime);
        let started = GrpcServer::start(&runtime, "test", "127.0.0.1:0", service, tls, None);
        let server = started.await.unwrap();
        let options = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let tls = options.try_into_client_tls_conf().unwrap();
        let target = format!("127.0.0.1:{}", server.port());
        let connection = Connection::new(&runtime, &target, tls, None, Rc::new(|_| {})).unwrap();
        let message = Bytes::from_static(b"hello");
        let answered = connection
            .invoke(UNARY, message.clone(), HeaderMap::new(), None)
            .await;
        assert_eq!(answered, Ok(message));
        server.close().await;
    });
}

/// The deadline of 292 years, which grpc-go caps the largest `grpc-timeout`
/// at, ends no call early on compio's timers.
#[test]
fn test_grpc_server_start_serves_a_call_of_292_years() {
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
        let channel = client(server.port());
        let gated = runtime.spawn(async move {
            let timeout = Some(Duration::from_secs(99_999_999 * 3600));
            call(&channel, GATED, HeaderMap::new(), timeout, b"").await
        });
        until(&runtime, || !service.events().is_empty()).await;
        runtime.sleep(Duration::from_millis(20)).await;
        service.open();
        assert_eq!(gated.await, Ok(vec![Bytes::from("opened")]));
        server.close().await;
    });
}

/// The servers of the cores that accept on one port each serve the calls of
/// the connections that their socket accepts.
#[test]
fn test_grpc_server_serve_serves_calls_on_a_socket_of_bind() {
    simulate(|runtime| async move {
        let sockets = bind("test", "127.0.0.1:0", cores(2)).await.unwrap();
        let serve =
            |socket| GrpcServer::serve(&runtime, "test", socket, Echo::new(&runtime), None, None);
        let servers: Vec<_> = sockets.into_iter().map(serve).collect();
        let port = servers[0].port();
        assert_eq!(servers[1].port(), port);
        for message in [&b"first"[..], b"second", b"third"] {
            let answered = unary(&client(port), message).await;
            assert_eq!(answered, Ok(vec![Bytes::copy_from_slice(message)]));
        }
        for server in servers {
            server.close().await;
        }
    });
}

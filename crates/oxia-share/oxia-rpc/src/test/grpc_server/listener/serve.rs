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

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::TcpStream;
use http::uri::Authority;
use http::{HeaderMap, HeaderValue};
use tracing::{Level, Span};

use super::fixtures::*;
use crate::client::{Client, build_endpoint};
use crate::grpc_server::{Call, GrpcServer, Service};
use oxia_error::{Code, Status};
use oxia_http::bind;
use oxia_logging::configure_logger;
use oxia_rt::Runtime;
use oxia_tls::TlsOptions;

/// A call over TCP, whose messages are longer than compio's buffer and than
/// h2's windows, both ways.
#[test]
fn test_grpc_server_start_serves_calls_over_tcp() {
    simulate(|runtime| async move {
        let server = start(&runtime, "127.0.0.1:0").await;
        let channel = client(server.port());
        let message: Bytes = (0..1 << 20).map(|i: u32| i as u8).collect();
        assert_eq!(unary(&channel, &message).await.unwrap(), vec![message]);
        server.close().await;
    });
}

/// A call over TCP has the `:authority` that the client sent, as it sent it:
/// a short name, an IP or another port isn't rewritten, so the public port
/// checks the authority that the client dialed, as grpc-go does. A request
/// without one, as a proxy of HTTP/1.1 forwards it, has its `host`, and none
/// once the headers are taken.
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
            assert!(answered.unwrap().is_empty());
            seen.extend([
                format!(r#"Some("{authority}") Some("v") Some(true)"#),
                "Some(127.0.0.1)".to_owned(),
                format!(r#"taken Some("v"), 0 left, Some("{authority}")"#),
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
                .flat_map(|head| [head, "Some(127.0.0.1)", "taken None, 0 left, None"])
                .map(str::to_owned),
        );
        assert_eq!(service.events(), seen);
        server.close().await;
    });
}

/// The authentication runs as a layer of grpc-compio's, on the peer and the
/// metadata of the call, and a call whose token the provider takes reaches
/// its handler.
#[test]
fn test_grpc_authentication_delegator_get_unary_interceptor_calls_handler_with_valid_token() {
    simulate(|runtime| async move {
        let (server, channel) = start_authenticated(&runtime, Echo::new(&runtime)).await;

        let answered = call(&channel, UNARY, with_token("good"), None, b"hello").await;

        assert_eq!(answered.unwrap(), vec![Bytes::from_static(b"hello")]);
        server.close().await;
    });
}

#[test]
fn test_grpc_authentication_delegator_get_unary_interceptor_rejects_missing_token() {
    simulate(|runtime| async move {
        let service = Echo::new(&runtime);
        let (server, channel) = start_authenticated(&runtime, service.clone()).await;

        let refused = call(&channel, HEAD, HeaderMap::new(), None, b"")
            .await
            .unwrap_err();

        assert_eq!(refused.code(), Code::Unauthenticated);
        assert_eq!(refused.message(), "unauthenticated: empty token");
        assert!(service.events().is_empty(), "{:?}", service.events());
        server.close().await;
    });
}

#[test]
fn test_grpc_server_serve_rejects_a_refused_token() {
    simulate(|runtime| async move {
        let (server, channel) = start_authenticated(&runtime, Echo::new(&runtime)).await;

        let refused = call(&channel, UNARY, with_token("bad"), None, b"hello")
            .await
            .unwrap_err();

        assert_eq!(refused.code(), Code::Unauthenticated);
        assert_eq!(refused.message(), "bad token: unauthenticated");
        server.close().await;
    });
}

#[test]
fn test_grpc_server_start_serves_calls_over_tls() {
    simulate(|runtime| async move {
        let service = Echo::new(&runtime);
        let tls = Some(server_tls());
        let started = GrpcServer::start(&runtime, "test", "127.0.0.1:0", service, tls, None);
        let server = started.await.unwrap();
        let options = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let tls = options.try_into_client_tls_conf().unwrap();
        let target = format!("127.0.0.1:{}", server.port());
        let connection = Client::new(build_endpoint(&target, tls).unwrap().connect_lazy());
        let message = Bytes::from_static(b"hello");
        let answered = connection
            .invoke(UNARY, message.clone(), HeaderMap::new(), None)
            .await;
        assert_eq!(answered.unwrap(), message);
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
        assert_eq!(gated.await.unwrap(), vec![Bytes::from("opened")]);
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
            assert_eq!(answered.unwrap(), vec![Bytes::copy_from_slice(message)]);
        }
        for server in servers {
            server.close().await;
        }
    });
}

/// Whether each call has a span.
#[derive(Default)]
struct Spans(RefCell<Vec<bool>>);

impl Service for Spans {
    async fn call(&self, _: Call) -> Status {
        self.0.borrow_mut().push(!Span::current().is_disabled());
        Status::new(Code::Ok, "")
    }
}

/// With the logger of the servers, a call has a span at debug and none at
/// info, their usual level: the logger leaves it out by the module of
/// grpc-compio that opens it, which another release may rename.
#[test]
fn test_grpc_server_calls_have_no_span_at_info() {
    let spans = Runtime::block_on_compio(|runtime| async move {
        let service = Rc::new(Spans::default());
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
        for level in [Level::DEBUG, Level::INFO] {
            configure_logger(level, false);
            unary(&channel, b"").await.unwrap();
        }
        server.close().await;
        service.0.take()
    });
    assert_eq!(spans.unwrap(), [true, false]);
}

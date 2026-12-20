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

use std::collections::{HashMap, VecDeque};
use std::future::pending;
use std::io;
use std::net::TcpListener as StdListener;
use std::sync::Arc;
use std::time::Duration;

use h2::server::SendResponse;
use oxia_proto::io::oxia::proto::v1::GetRequest;
use oxia_runtime::Simulation;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};

use super::*;
use crate::constant::ProtocolError;
use crate::rpc::grpc::decode_timeout;
use crate::rpc::grpc_server::{Call, GrpcServer, Service, serve_connection};
use crate::rpc::tcp::TlsIo;
use crate::security::TlsOptions;
use crate::security::tests::{Authority, TempDir};

#[test]
fn test_connection_invoke_returns_the_response() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let message = Bytes::from(vec![7; 1 << 20]);
        let response = connection
            .invoke(UNARY, message.clone(), HeaderMap::new(), None)
            .await;
        assert_eq!(response, Ok(message));
        server.close().await;
    });
}

#[test]
fn test_connection_invoke_returns_the_status_of_the_server() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let status = invoke(&connection, "/test.Fake/Fail").await.unwrap_err();
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(status.message(), "oxia: invalid term");
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        let status = invoke(&connection, "/test.Fake/Percent").await.unwrap_err();
        assert_eq!(status, Status::new(Code::Aborted, "100% \u{2713}"));
        let status = invoke(&connection, "/test.Fake/Unknown").await.unwrap_err();
        assert_eq!(status.code(), Code::Unimplemented);
        server.close().await;
    });
}

#[test]
fn test_connection_invoke_fails_without_a_single_response() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let target = format!("127.0.0.1:{}", server.0.port());
        for connection in [connection, connect_in_tree(&runtime, &target)] {
            for method in ["/test.Fake/Empty", "/test.Fake/Twice"] {
                let status = invoke(&connection, method).await.unwrap_err();
                assert_eq!(status.code(), Code::Internal, "{method}");
                assert!(
                    status.message().starts_with("cardinality violation"),
                    "{status}"
                );
            }
        }
        server.close().await;
    });
}

#[test]
fn test_connection_invoke_fails_with_unavailable_when_dial_fails() {
    run(|runtime| async move {
        let port = free_port();
        let connection = connect(&runtime, &format!("127.0.0.1:{port}"));
        let status = invoke(&connection, UNARY).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status}");
        let target = format!("127.0.0.1:{port}");
        assert!(status.message().contains(&target), "{status}");
    });
}

#[test]
fn test_connection_invoke_fails_with_deadline_exceeded() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let timeout = Some(Duration::from_millis(100));
        let invoked = connection.invoke(HANG, Bytes::new(), HeaderMap::new(), timeout);
        // The code: grpc-compio's message isn't grpc-go's
        let status = invoked.await.unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded, "{status}");
        let fake = server_fake(&server);
        until(&runtime, || {
            fake.events().contains(&"hang ended".to_owned())
        })
        .await;
        server.close().await;
    });
}

#[test]
fn test_connection_invoke_fails_with_deadline_exceeded_before_it_opens() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let timeout = Some(Duration::ZERO);
        let invoked = connection.invoke(UNARY, Bytes::new(), HeaderMap::new(), timeout);
        // The code: grpc-compio's message isn't grpc-go's
        let status = invoked.await.unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded, "{status}");
        server.close().await;
    });
}

#[test]
fn test_connection_new_stream_streams_a_client_streaming_call() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let stream = connection
            .new_stream(
                "/test.Fake/Collect",
                RpcType::ClientStream,
                HeaderMap::new(),
                None,
            )
            .await
            .unwrap();
        let stream = GenericClientStream::<GetRequest, GetRequest>::new(stream);
        for key in ["a", "b", "c"] {
            let request = GetRequest {
                key: key.into(),
                ..Default::default()
            };
            stream.send(&request).await.unwrap();
        }
        let response = stream.close_and_recv().await.unwrap();
        assert_eq!(response.key, b"abc");
        server.close().await;
    });
}

#[test]
fn test_connection_new_stream_streams_both_ways_with_backpressure() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let stream = connection
            .new_stream(BIDI, RpcType::BidiStream, HeaderMap::new(), None)
            .await;
        let stream = Rc::new(stream.unwrap());
        const COUNT: usize = 200;
        let message = |i: usize| Bytes::from(vec![i as u8; 64 * 1024 + i]);
        let sending = {
            let stream = Rc::clone(&stream);
            runtime.spawn(async move {
                for i in 0..COUNT {
                    stream.send_msg(message(i)).await.unwrap();
                }
                stream.close_send();
            })
        };
        for i in 0..COUNT {
            assert_eq!(stream.recv_msg().await, Ok(Some(message(i))), "{i}");
        }
        assert_eq!(stream.recv_msg().await, Ok(None));
        sending.await;
        server.close().await;
    });
}

#[test]
fn test_connection_new_stream_holds_back_a_sender_that_the_server_doesnt_read() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let stream = connection
            .new_stream(HANG, RpcType::BidiStream, HeaderMap::new(), None)
            .await
            .unwrap();
        let mut sent = 0;
        let message = Bytes::from(vec![0; 16 * 1024]);
        while runtime
            .timeout(Duration::from_millis(200), stream.send_msg(message.clone()))
            .await
            .is_ok()
        {
            sent += 1;
            assert!(sent < 1000, "the window doesn't hold the sender back");
        }
        drop(stream);
        let fake = server_fake(&server);
        until(&runtime, || {
            fake.events().contains(&"hang ended".to_owned())
        })
        .await;
        server.close().await;
    });
}

/// A response that ends without `grpc-status` fails the call with `Unknown`,
/// as grpc-go reads it, on either transport. grpc-go keeps its
/// `grpc-message`, as the in-tree transport does; grpc-compio gives a message
/// of its own.
#[test]
fn test_connection_invoke_reads_a_missing_grpc_status_as_unknown() {
    run(|runtime| async move {
        let listener = compio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
        let _answering = runtime.spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let io = crate::rpc::tcp::TcpIo::new(stream);
                let mut connection = h2::server::handshake(io).await.unwrap();
                while let Some(Ok((_, mut respond))) = connection.accept().await {
                    let head = response(&[("content-type", "application/grpc")]);
                    let mut stream = respond.send_response(head, false).unwrap();
                    stream
                        .send_trailers(headers(&[("grpc-message", "why")]))
                        .unwrap();
                }
            }
        });
        let status = invoke(&connect(&runtime, &target), UNARY)
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unknown, "{status}");
        let in_tree = invoke(&connect_in_tree(&runtime, &target), UNARY).await;
        assert_eq!(in_tree, Err(Status::new(Code::Unknown, "why")));
    });
}

/// Metadata past gRPC C++'s 16 KiB, such as a large bearer token, goes
/// through both ways, as grpc-go takes up to 16 MiB.
#[test]
fn test_connection_invoke_sends_metadata_as_large_as_grpc_go_takes() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let mut metadata = HeaderMap::new();
        let large = HeaderValue::try_from("a".repeat(20 << 10)).unwrap();
        metadata.insert("x-large", large);
        let message = Bytes::from_static(b"large");
        let response = connection
            .invoke(UNARY, message.clone(), metadata, None)
            .await;
        assert_eq!(response, Ok(message));
        server.close().await;
    });
}

#[test]
fn test_connection_invoke_sends_the_metadata() {
    run(|runtime| async move {
        let fake = Fake::new();
        let server = start(&runtime, &fake).await;
        let supplier: MetadataValueSupplier =
            Rc::new(|| HashMap::from([("instance-id".to_owned(), "instance-1".to_owned())]));
        let target = format!("127.0.0.1:{}", server.port());
        let connection = Connection::new(
            &runtime,
            &target,
            None,
            Some(supplier),
            Rc::new(|_| {}),
            Rc::new(TcpDialer),
        )
        .unwrap();
        let mut metadata = HeaderMap::new();
        metadata.insert("shard-id", HeaderValue::from_static("1"));
        let timeout = Some(Duration::from_secs(60));
        let invoked = connection.invoke(METADATA, Bytes::new(), metadata, timeout);
        invoked.await.unwrap();
        let events = fake.events();
        let [event] = events.as_slice() else {
            panic!("{events:?}");
        };
        assert!(
            event == r#"Some("1") Some("instance-1") Some(true)"#,
            "{event}"
        );
        server.close().await;
    });
}

#[test]
fn test_connection_invoke_refuses_a_malformed_method() {
    run(|runtime| async move {
        let connection = connect(&runtime, "127.0.0.1:1");
        let status = invoke(&connection, "no slash").await.unwrap_err();
        // grpc-go sends the path, and its server refuses it as unimplemented;
        // grpc-compio refuses it up front, with the same code
        assert_eq!(status.code(), Code::Unimplemented, "{status}");
        // The in-tree transport can't make it a path
        let in_tree = connect_in_tree(&runtime, "127.0.0.1:1");
        let status = invoke(&in_tree, "no slash").await.unwrap_err();
        let expected = Status::new(Code::Internal, r#"malformed method name "no slash""#);
        assert_eq!(status, expected);
        let supplier: MetadataValueSupplier =
            Rc::new(|| HashMap::from([("bad key".to_owned(), String::new())]));
        let connection = Connection::new(
            &runtime,
            "127.0.0.1:1",
            None,
            Some(supplier),
            Rc::new(|_| {}),
            Rc::new(TcpDialer),
        )
        .unwrap();
        let status = invoke(&connection, UNARY).await.unwrap_err();
        assert_eq!(status.code(), Code::Internal);
    });
}

#[test]
fn test_connection_new_rejects_malformed_targets() {
    run(|runtime| async move {
        for target in [
            "%zz://invalid",
            "localhost",
            "user@localhost:1",
            "tls://localhost",
        ] {
            let status = Connection::new(
                &runtime,
                target,
                None,
                None,
                Rc::new(|_| {}),
                Rc::new(TcpDialer),
            )
            .unwrap_err();
            assert_eq!(status.code(), Code::InvalidArgument, "{target}");
            assert!(
                status.message().starts_with("error connecting to"),
                "{target}"
            );
        }
    });
}

#[test]
fn test_connection_reconnects_to_restarted_server() {
    run(|runtime| async move {
        let fake = Fake::new();
        let server = start(&runtime, &fake).await;
        let target = format!("127.0.0.1:{}", server.port());
        let connection = connect(&runtime, &target);
        assert!(invoke(&connection, UNARY).await.is_ok());
        server.close().await;
        let status = invoke(&connection, UNARY).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status}");
        let server =
            GrpcServer::start(&runtime, "test", &target, Rc::clone(&fake), None, None).await;
        let server = server.unwrap();
        let mut answered = false;
        // About 3 s: the redial waits for gRPC's connection backoff, 1 s with
        // a jitter of 20%
        for _ in 0..300 {
            if invoke(&connection, UNARY).await.is_ok() {
                answered = true;
                break;
            }
            runtime.sleep(Duration::from_millis(10)).await;
        }
        assert!(answered);
        server.close().await;
    });
}

#[test]
fn test_connection_reconnects_to_new_address_of_restarted_server() {
    run(|runtime| async move {
        let fake = Fake::new();
        let old = start(&runtime, &fake).await;
        let dialer = MemoryDialer::new(&runtime);
        dialer.resolve_to(format!("127.0.0.1:{}", old.port()));
        let connection = Connection::new(
            &runtime,
            "oxia.test:6649",
            None,
            None,
            Rc::new(|_| {}),
            Rc::clone(&dialer) as Rc<dyn Dialer>,
        )
        .unwrap();
        assert!(invoke(&connection, UNARY).await.is_ok());

        old.close().await;
        let new = start(&runtime, &fake).await;
        dialer.resolve_to(format!("127.0.0.1:{}", new.port()));
        let mut answered = false;
        for _ in 0..100 {
            if invoke(&connection, UNARY).await.is_ok() {
                answered = true;
                break;
            }
            runtime.sleep(Duration::from_millis(10)).await;
        }
        assert!(answered);
        let dials = dialer.dials();
        assert!(dials.len() > 1);
        assert!(dials.iter().all(|dialed| dialed == "oxia.test:6649"));
        new.close().await;
    });
}

#[test]
fn test_connection_drop_stops_the_health_checks() {
    run(|runtime| async move {
        let fake = Fake::new();
        let server = start(&runtime, &fake).await;
        let target = format!("127.0.0.1:{}", server.port());
        let connection = Connection::with_health_config(
            &runtime,
            &target,
            None,
            None,
            Rc::new(|_| {}),
            Rc::new(TcpDialer),
            Duration::from_millis(10),
            Duration::from_secs(1),
        )
        .unwrap();
        let weak = Rc::downgrade(&connection);
        drop(connection);
        runtime.sleep(Duration::from_millis(50)).await;
        assert!(weak.upgrade().is_none());
        server.close().await;
    });
}

#[test]
fn test_connection_transport_shares_one_dial() {
    run(|runtime| async move {
        let fake = Fake::new();
        let server = start(&runtime, &fake).await;
        let target = format!("127.0.0.1:{}", server.port());
        let connection = connect_in_tree(&runtime, &target);
        let mut first = pin!(connection.transport());
        let mut second = pin!(connection.transport());
        let (mut one, mut other) = (None, None);
        poll_fn(|cx| {
            if one.is_none()
                && let Poll::Ready(http2) = first.as_mut().poll(cx)
            {
                one = Some(http2.unwrap());
            }
            if other.is_none()
                && let Poll::Ready(http2) = second.as_mut().poll(cx)
            {
                other = Some(http2.unwrap());
            }
            if one.is_some() && other.is_some() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        assert!(Rc::ptr_eq(&one.unwrap(), &other.unwrap()));
        server.close().await;
    });
}

/// A dial that the server never answers fails after grpc-go's 20 s: the
/// queue of its listener is full, so the system drops the dial's SYN. Only on
/// Linux: macOS keeps accepting dials past a listen backlog of 0, so its queue
/// never fills and no dial to a local listener times out.
#[cfg(target_os = "linux")]
#[test]
fn test_connection_invoke_fails_with_unavailable_when_the_dial_times_out() {
    run(|runtime| async move {
        let listener = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None);
        let listener = listener.unwrap();
        let address: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
        listener.bind(&address.into()).unwrap();
        listener.listen(0).unwrap();
        let address = listener.local_addr().unwrap().as_socket().unwrap();
        let mut queued = Vec::new();
        let wait = Duration::from_millis(200);
        while let Ok(stream) = std::net::TcpStream::connect_timeout(&address, wait) {
            queued.push(stream);
            assert!(queued.len() < 100, "the queue of the listener doesn't fill");
        }
        let connection = connect(&runtime, &address.to_string());
        // The in-tree transport's dial times out at the same time, as Go's
        let in_tree = connect_in_tree(&runtime, &address.to_string());
        let started = runtime.now();
        let in_tree = runtime.spawn(async move { invoke(&in_tree, UNARY).await });
        let status = invoke(&connection, UNARY).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status}");
        assert!(status.message().contains(&address.to_string()), "{status}");
        let status = in_tree.await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status}");
        let expected = format!("dial tcp {address}: i/o timeout");
        assert!(status.message().contains(&expected), "{status}");
        assert!(runtime.now() - started >= MIN_CONNECT_TIMEOUT);
    });
}

#[test]
fn test_connection_dials_with_its_dialer() {
    simulate(|runtime| async move {
        let dialer = MemoryDialer::new(&runtime);
        let connection = Connection::new(
            &runtime,
            "server:6649",
            None,
            None,
            Rc::new(|_| {}),
            Rc::clone(&dialer) as Rc<dyn Dialer>,
        )
        .unwrap();
        let message = Bytes::from_static(b"in memory");
        let response = connection
            .invoke(UNARY, message.clone(), HeaderMap::new(), None)
            .await;
        assert_eq!(response, Ok(message));
        assert_eq!(dialer.dials(), ["server:6649"]);
    });
}

#[test]
fn test_connection_invoke_fails_with_the_status_of_its_dialer() {
    simulate(|runtime| async move {
        let dialer = MemoryDialer::new(&runtime);
        dialer.refuse.set(true);
        let connection =
            Connection::new(&runtime, "server:6649", None, None, Rc::new(|_| {}), dialer).unwrap();
        let status = invoke(&connection, UNARY).await.unwrap_err();
        assert_eq!(status, Status::new(Code::Unavailable, "refused"));
    });
}

#[test]
fn test_client_stream_recv_msg_fails_with_internal_on_a_malformed_response() {
    let status = simulate(|runtime| async move {
        let (client, mut server) = duplex(1 << 16);
        let http2 = Rc::new(handshake(&runtime, client).await.unwrap());
        let stream = open(&runtime, &http2, None).await;
        let mut block = Vec::new();
        for (name, value) in [(":status", "200"), ("connection", "close")] {
            block.push(0);
            for part in [name, value] {
                block.push(u8::try_from(part.len()).unwrap());
                block.extend_from_slice(part.as_bytes());
            }
        }
        let len = u32::try_from(block.len()).unwrap().to_be_bytes();
        let mut frames = vec![0, 0, 0, 4, 0, 0, 0, 0, 0];
        frames.extend_from_slice(&[len[1], len[2], len[3], 1, 4, 0, 0, 0, 1]);
        frames.extend_from_slice(&block);
        server.write_all(&frames).await.unwrap();
        let (mut read, _write) = tokio::io::split(server);
        let reading = runtime.spawn(async move {
            let mut buf = vec![0; 1 << 16];
            while read.read(&mut buf).await.unwrap_or(0) > 0 {}
        });
        let status = stream.recv_msg().await.unwrap_err();
        drop(reading);
        status
    });
    assert_eq!(status.code(), Code::Internal, "{status}");
}

#[test]
fn test_connection_dials_name_of_tls_target() {
    run(|runtime| async move {
        let connection = connect(&runtime, "tls://oxia.test:6649");

        assert_eq!(connection.address, "oxia.test:6649");
        let tls = connection.tls.as_ref().unwrap();
        assert_eq!(tls.server_name, "oxia.test");
        assert_eq!(tls.config.alpn_protocols, [b"h2".to_vec()]);
    });
}

#[test]
fn test_connection_calls_a_server_of_tls() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls");
        let ca = Authority::new("CA");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, server_tls(&dir, &ca, "127.0.0.1")).await;
        let client = TlsOptions {
            enabled: Some(true),
            trusted_ca_file: dir.write("ca.pem", &ca.pem),
            ..TlsOptions::default()
        };
        let connection = connect_tls(&runtime, &server, client);

        invoke(&connection, UNARY).await.unwrap();
    });
}

#[test]
fn test_connection_calls_a_server_of_tls_by_its_server_name() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-name");
        let ca = Authority::new("CA");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, server_tls(&dir, &ca, "oxia.test")).await;
        let client = TlsOptions {
            enabled: Some(true),
            trusted_ca_file: dir.write("ca.pem", &ca.pem),
            server_name: "oxia.test".to_owned(),
            ..TlsOptions::default()
        };
        let connection = connect_tls(&runtime, &server, client);

        invoke(&connection, UNARY).await.unwrap();
    });
}

/// A client without TLS fails a server of TLS, as in Go's
/// `TestClientHandshakeFailByNoTlsConfig`.
#[test]
fn test_connection_fails_a_server_of_tls_without_tls() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-plain");
        let ca = Authority::new("CA");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, server_tls(&dir, &ca, "127.0.0.1")).await;
        let connection = connect(&runtime, &format!("127.0.0.1:{}", server.port()));

        let status = invoke(&connection, UNARY).await.unwrap_err();

        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    });
}

/// A target of TLS trusts the authorities of the system, which don't know a
/// private one.
#[test]
fn test_connection_fails_an_untrusted_server_of_tls() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-untrusted");
        let ca = Authority::new("CA");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, server_tls(&dir, &ca, "127.0.0.1")).await;
        let connection = connect(&runtime, &format!("tls://127.0.0.1:{}", server.port()));

        let status = invoke(&connection, UNARY).await.unwrap_err();

        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        let expected = "transport: authentication handshake failed";
        assert!(status.message().contains(expected), "{status:?}");
    });
}

/// As Go's `TestClientHandshakeWithInsecure`.
#[test]
fn test_connection_skips_the_verification_when_insecure() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-insecure");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, dir.key_pair("server")).await;
        let client = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let connection = connect_tls(&runtime, &server, client);

        invoke(&connection, UNARY).await.unwrap();
    });
}

/// A server of TLS that doesn't choose HTTP/2 with ALPN fails, as grpc-go
/// fails it.
#[test]
fn test_connection_fails_a_server_of_tls_without_alpn() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-alpn");
        let tls = dir.key_pair("server").try_into_server_tls_conf();
        let mut config = (*tls.unwrap().unwrap()).clone();
        config.alpn_protocols.clear();
        let acceptor = compio_tls::TlsAcceptor::from(Arc::new(config));
        let listener = compio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepting = runtime.spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            acceptor.accept(stream).await
        });
        let client = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let tls = client.try_into_client_tls_conf().unwrap();
        let target = format!("127.0.0.1:{port}");
        let connection = Connection::new(
            &runtime,
            &target,
            tls,
            None,
            Rc::new(|_| {}),
            Rc::new(TcpDialer),
        )
        .unwrap();

        let status = invoke(&connection, UNARY).await.unwrap_err();

        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        let expected = "missing selected ALPN property";
        assert!(status.message().contains(expected), "{status:?}");
        accepting.await.unwrap();
    });
}

#[test]
fn test_connection_fails_the_call_when_a_server_of_tls_resets_the_connection() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-reset");
        let tls = dir.key_pair("server").try_into_server_tls_conf();
        let acceptor = compio_tls::TlsAcceptor::from(tls.unwrap().unwrap());
        let listener = compio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = runtime.clone();
        let accepting = runtime.spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            socket2::SockRef::from(&stream)
                .set_linger(Some(Duration::ZERO))
                .unwrap();
            let mut stream = TlsIo::new(acceptor.accept(stream).await.unwrap());
            let mut request = vec![0; 1 << 16];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            server.sleep(Duration::from_millis(100)).await;
        });
        let client = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let tls = client.try_into_client_tls_conf().unwrap();
        let target = format!("127.0.0.1:{port}");
        let connection = Connection::new(
            &runtime,
            &target,
            tls,
            None,
            Rc::new(|_| {}),
            Rc::new(TcpDialer),
        )
        .unwrap();

        let status = invoke(&connection, UNARY).await.unwrap_err();

        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        accepting.await;
    });
}

/// A server that requires the certificate of its clients refuses a client
/// without one, as in Go's `TestClientHandshakeByAuthFail`, and takes one
/// that its authority issued.
#[test]
fn test_connection_presents_its_certificate_to_a_server_of_mutual_tls() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-mtls");
        let ca = Authority::new("CA");
        let ca_file = dir.write("ca.pem", &ca.pem);
        let fake = Fake::new();
        let server_options = TlsOptions {
            trusted_ca_file: ca_file.clone(),
            client_auth: true,
            ..server_tls(&dir, &ca, "127.0.0.1")
        };
        let server = tls_server(&runtime, &fake, server_options).await;
        let anonymous = TlsOptions {
            enabled: Some(true),
            trusted_ca_file: ca_file.clone(),
            ..TlsOptions::default()
        };
        let (cert, key) = ca.issue("client", &["client"]);
        let client = TlsOptions {
            cert_file: dir.write("client-cert.pem", &cert),
            key_file: dir.write("client-key.pem", &key),
            ..anonymous.clone()
        };

        let connection = connect_tls(&runtime, &server, anonymous);
        assert!(invoke(&connection, UNARY).await.is_err(), "no certificate");

        let connection = connect_tls(&runtime, &server, client);
        invoke(&connection, UNARY).await.unwrap();
    });
}

#[test]
fn test_connection_close_stops_health_ping_in_flight() {
    run(|runtime| async move {
        let fake = Fake::new();
        fake.health.set(Health::Blocking);
        let server = start(&runtime, &fake).await;
        let target = format!("127.0.0.1:{}", server.port());
        let failed = Rc::new(Cell::new(false));
        let on_failure: ConnectionFailureCallback = {
            let failed = Rc::clone(&failed);
            Rc::new(move |_| failed.set(true))
        };
        let connection = Connection::with_health_config(
            &runtime,
            &target,
            None,
            None,
            on_failure,
            Rc::new(TcpDialer),
            Duration::from_millis(1),
            Duration::from_secs(3600),
        )
        .unwrap();
        until(&runtime, || fake.events().contains(&"check".to_owned())).await;
        connection.close();
        until(&runtime, || {
            fake.events().contains(&"check ended".to_owned())
        })
        .await;
        assert!(!connection.disconnected.get());
        assert!(!failed.get());
        drop(server);
    });
}

#[test]
fn test_connection_close_fails_the_calls() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let stream = connection
            .new_stream(BIDI, RpcType::BidiStream, HeaderMap::new(), None)
            .await
            .unwrap();
        connection.close();
        connection.close();
        // The code: grpc-compio's message isn't grpc-go's
        let status = stream.recv_msg().await.unwrap_err();
        assert_eq!(status.code(), Code::Canceled, "{status}");
        assert_eq!(invoke(&connection, UNARY).await, Err(client_conn_closing()));

        // The in-tree transport gives grpc-go's status, to both
        let in_tree = connect_in_tree(&runtime, &format!("127.0.0.1:{}", server.0.port()));
        let stream = in_tree
            .new_stream(BIDI, RpcType::BidiStream, HeaderMap::new(), None)
            .await
            .unwrap();
        in_tree.close();
        assert_eq!(stream.recv_msg().await, Err(client_conn_closing()));
        assert_eq!(invoke(&in_tree, UNARY).await, Err(client_conn_closing()));
        server.close().await;
    });
}

#[test]
fn test_connection_close_while_dialing_fails_the_call() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let target = format!("127.0.0.1:{}", server.0.port());
        for connection in [connection, connect_in_tree(&runtime, &target)] {
            let invoked = invoke(&connection, UNARY);
            let mut invoked = pin!(invoked);
            assert!(poll_once(invoked.as_mut()).await.is_pending());
            connection.close();
            assert_eq!(invoked.await, Err(client_conn_closing()));
        }
        server.close().await;
    });
}

/// A server name that TLS refuses fails the calls as grpc-go's handshake
/// does.
#[test]
fn test_connection_fails_calls_with_a_server_name_that_tls_refuses() {
    run(|runtime| async move {
        let dir = TempDir::new("connection-tls-bad-name");
        let ca = Authority::new("CA");
        let fake = Fake::new();
        let server = tls_server(&runtime, &fake, server_tls(&dir, &ca, "oxia.test")).await;
        let client = TlsOptions {
            enabled: Some(true),
            trusted_ca_file: dir.write("ca.pem", &ca.pem),
            server_name: "oxia test".to_owned(),
            ..TlsOptions::default()
        };
        let connection = connect_tls(&runtime, &server, client);

        let failed = invoke(&connection, UNARY).await.unwrap_err();

        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        let expected = "transport: authentication handshake failed: ";
        assert!(failed.message().contains(expected), "{failed:?}");
        assert!(failed.message().contains("oxia test"), "{failed:?}");
    });
}

#[test]
fn test_connection_drop_while_dialing_completes_the_dial() {
    run(|runtime| async move {
        // The dial of the in-tree transport, which TCP's dialer doesn't use
        let fake = Fake::new();
        let server = ServerOf(start(&runtime, &fake).await, fake);
        let target = format!("127.0.0.1:{}", server.0.port());
        let connection = connect_in_tree(&runtime, &target);
        let dial = {
            let invoked = invoke(&connection, UNARY);
            let mut invoked = pin!(invoked);
            assert!(poll_once(invoked.as_mut()).await.is_pending());
            let Transport::Connecting(dial) = &*connection.transport.borrow() else {
                panic!("not dialing");
            };
            Rc::clone(dial)
        };
        drop(connection);
        let dialed = poll_fn(|cx| dial.poll_result(cx)).await;
        assert!(dialed.is_ok());
        server.close().await;
    });
}

#[test]
fn test_generic_client_stream_recv_fails_on_a_message_that_doesnt_decode() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let target = format!("127.0.0.1:{}", server.0.port());
        for connection in [connection, connect_in_tree(&runtime, &target)] {
            let stream = connection
                .new_stream(BIDI, RpcType::BidiStream, HeaderMap::new(), None)
                .await
                .unwrap();
            let stream = GenericClientStream::<GetRequest, HealthCheckRequest>::new(stream);
            let request = GetRequest {
                key: vec![0xff],
                ..Default::default()
            };
            stream.send(&request).await.unwrap();
            let status = stream.recv().await.unwrap_err();
            assert_eq!(status.code(), Code::Internal);
            assert!(
                status.message().starts_with("grpc: failed to unmarshal"),
                "{status}"
            );
            assert_eq!(stream.recv().await, Err(status));
            stream.close_send();
            assert!(format!("{stream:?}").starts_with("ClientStream"));
        }
        server.close().await;
    });
}

#[test]
fn test_generic_client_stream_recv_takes_the_messages() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let stream = connection
            .new_stream(BIDI, RpcType::BidiStream, HeaderMap::new(), None)
            .await
            .unwrap();
        let stream = GenericClientStream::<GetRequest, GetRequest>::new(stream);
        let request = GetRequest {
            key: b"k".to_vec(),
            ..Default::default()
        };
        stream.send(&request).await.unwrap();
        assert_eq!(stream.recv().await.unwrap().unwrap().key, b"k");
        stream.close_send();
        assert_eq!(stream.recv().await, Ok(None));
        server.close().await;
    });
}

#[test]
fn test_connection_debug() {
    run(|runtime| async move {
        let connection = connect(&runtime, "127.0.0.1:1");
        assert_eq!(connection.target(), "127.0.0.1:1");
        let debug = format!("{connection:?}");
        assert!(
            debug.starts_with(r#"Connection { target: "127.0.0.1:1""#),
            "{debug}"
        );
    });
}

#[test]
fn test_client_stream_recv_msg_returns_the_server_reset() {
    for (reason, expected) in [
        (Reason::CANCEL, Code::Canceled),
        (Reason::REFUSED_STREAM, Code::Unavailable),
        (Reason::INTERNAL_ERROR, Code::Internal),
    ] {
        let status = simulate(|runtime| async move {
            let (http2, server) = pair(&runtime).await;
            let stream = open(&runtime, &http2, None).await;
            let (_, mut respond) = server.next(&runtime).await;
            respond.send_reset(reason);
            stream.recv_msg().await.unwrap_err()
        });
        let message = format!("stream terminated by RST_STREAM with error code: {reason:?}");
        assert_eq!(status, Status::new(expected, message));
    }
}

#[test]
fn test_client_stream_recv_msg_takes_a_cancel_after_the_deadline_as_deadline_exceeded() {
    let status = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        let stream = open(&runtime, &http2, Some(Duration::from_millis(100))).await;
        let (_, mut respond) = server.next(&runtime).await;
        runtime.sleep(Duration::from_millis(100)).await;
        respond.send_reset(Reason::CANCEL);
        stream.recv_msg().await.unwrap_err()
    });
    assert_eq!(status.code(), Code::DeadlineExceeded);
}

#[test]
fn test_client_stream_recv_msg_reads_the_status_of_the_response() {
    let ok = || response(&[("content-type", "application/grpc")]);
    let cases: Vec<Case> = vec![
        (
            "trailers only",
            response(&[
                ("content-type", "application/grpc"),
                ("grpc-status", "5"),
                ("grpc-message", "gone%20away%"),
            ]),
            None,
            b"",
            Status::new(Code::NotFound, "gone away%"),
        ),
        (
            "no trailers",
            ok(),
            None,
            b"\0\0\0\0\0",
            Status::new(
                Code::Internal,
                "server closed the stream without sending trailers",
            ),
        ),
        (
            "no grpc-status",
            ok(),
            Some(headers(&[("grpc-message", "why")])),
            b"",
            Status::new(Code::Unknown, "why"),
        ),
        (
            "malformed grpc-status",
            ok(),
            Some(headers(&[("grpc-status", "x")])),
            b"",
            Status::new(Code::Unknown, r#"transport: malformed grpc-status: "x""#),
        ),
        (
            "a code that grpc-go keeps",
            ok(),
            Some(headers(&[("grpc-status", "99")])),
            b"",
            Status::new(Code::Unknown, ""),
        ),
        (
            "malformed binary trailer",
            ok(),
            Some(headers(&[("grpc-status", "0"), ("x-bin", "a")])),
            b"",
            Status::new(
                Code::Internal,
                "transport: malformed x-bin: illegal base64 data",
            ),
        ),
        (
            "malformed binary header",
            response(&[("content-type", "application/grpc"), ("x-bin", "a")]),
            None,
            b"",
            Status::new(
                Code::Internal,
                "transport: malformed x-bin: illegal base64 data",
            ),
        ),
        (
            "not gRPC",
            response(&[("content-type", "text/html")]),
            None,
            b"",
            Status::new(
                Code::Unknown,
                "unexpected HTTP status code received from server: 200 (OK); transport: \
                 received unexpected content-type \"text/html\"",
            ),
        ),
        (
            "a partial message",
            ok(),
            Some(headers(&[("grpc-status", "0")])),
            b"\0\0\0\0\x05ab",
            Status::new(Code::Internal, "unexpected EOF"),
        ),
        (
            "a message over the limit",
            ok(),
            None,
            b"\0\x7f\0\0\0",
            Status::new(
                Code::ResourceExhausted,
                "message of 2130706432 bytes is over the limit of 268435456 bytes",
            ),
        ),
    ];
    for (name, head, trailers, data, expected) in cases {
        let status = simulate(|runtime| async move {
            let (http2, server) = pair(&runtime).await;
            let stream = open(&runtime, &http2, None).await;
            let (_, mut respond) = server.next(&runtime).await;
            let end = trailers.is_none() && data.is_empty();
            let mut send = respond.send_response(head, end).unwrap();
            if !data.is_empty() {
                send.send_data(Bytes::copy_from_slice(data), trailers.is_none())
                    .unwrap();
            }
            if let Some(trailers) = trailers {
                send.send_trailers(trailers).unwrap();
            }
            let mut received = Vec::new();
            let status = loop {
                match stream.recv_msg().await {
                    Ok(Some(message)) => received.push(message),
                    Ok(None) => break Status::new(Code::Ok, ""),
                    Err(status) => break status,
                }
            };
            assert_eq!(
                stream.recv_msg().await.err(),
                Some(status.clone()),
                "{name}"
            );
            status
        });
        assert_eq!(status, expected, "{name}");
    }
}

#[test]
fn test_client_stream_recv_msg_reads_the_details_of_the_status() {
    let status = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        let stream = open(&runtime, &http2, None).await;
        let (_, mut respond) = server.next(&runtime).await;
        let expected: Status = ProtocolError::NodeIsNotLeader.into();
        let details = crate::rpc::grpc::encode_details(&expected).unwrap();
        let mut head = response(&[("content-type", "application/grpc"), ("grpc-status", "10")]);
        let details = HeaderValue::try_from(details).unwrap();
        head.headers_mut().insert(GRPC_STATUS_DETAILS_BIN, details);
        respond.send_response(head, true).unwrap();
        let status = stream.recv_msg().await.unwrap_err();
        assert_eq!(status, expected);
        status
    });
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::NodeIsNotLeader)
    );
}

#[test]
fn test_client_stream_recv_msg_fails_when_the_connection_breaks() {
    let status = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        let stream = open(&runtime, &http2, None).await;
        let (_, respond) = server.next(&runtime).await;
        drop(respond);
        drop(server);
        stream.recv_msg().await.unwrap_err()
    });
    assert_eq!(status.code(), Code::Unavailable, "{status}");
}

#[test]
fn test_client_stream_recv_msg_fails_when_the_connection_breaks_mid_response() {
    let status = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        let stream = open(&runtime, &http2, None).await;
        let (_, mut respond) = server.next(&runtime).await;
        let head = response(&[("content-type", "application/grpc")]);
        let mut send = respond.send_response(head, false).unwrap();
        send.send_data(Bytes::from_static(b"\0\0\0\0\x01a"), false)
            .unwrap();
        assert_eq!(stream.recv_msg().await, Ok(Some(Bytes::from_static(b"a"))));
        drop(server);
        stream.recv_msg().await.unwrap_err()
    });
    assert_eq!(status.code(), Code::Unavailable, "{status}");
}

#[test]
fn test_client_stream_send_msg_returns_the_status_once_the_call_ended() {
    let (status, reset) = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        let stream = open(&runtime, &http2, None).await;
        let (_, mut respond) = server.next(&runtime).await;
        let head = response(&[("content-type", "application/grpc"), ("grpc-status", "10")]);
        respond.send_response(head, true).unwrap();
        assert_eq!(stream.recv_msg().await.unwrap_err().code(), Code::Aborted);
        let status = stream.send_msg(Bytes::new()).await.unwrap_err();
        let reset = poll_fn(|cx| respond.poll_reset(cx)).await;
        (status, reset.unwrap())
    });
    assert_eq!(status.code(), Code::Aborted);
    assert_eq!(reset, Reason::NO_ERROR);
}

#[test]
fn test_client_stream_send_msg_returns_the_server_reset() {
    let status = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        let stream = open(&runtime, &http2, None).await;
        let (_, mut respond) = server.next(&runtime).await;
        let message = Bytes::from(vec![0; 100_000]);
        stream.send_msg(message.clone()).await.unwrap();
        let sending = stream.send_msg(message);
        let mut sending = pin!(sending);
        assert!(poll_once(sending.as_mut()).await.is_pending());
        respond.send_reset(Reason::CANCEL);
        sending.await.unwrap_err()
    });
    assert_eq!(status.code(), Code::Canceled);
}

#[test]
fn test_client_stream_send_msg_fails_after_close_send() {
    let status = simulate(|runtime| async move {
        let (http2, _server) = pair(&runtime).await;
        let stream = open(&runtime, &http2, None).await;
        stream.close_send();
        stream.close_send();
        stream.send_msg(Bytes::new()).await.unwrap_err()
    });
    assert_eq!(
        status,
        Status::new(Code::Internal, "SendMsg called after CloseSend")
    );
}

#[test]
fn test_client_stream_send_msg_fails_with_deadline_exceeded_while_it_waits() {
    let (status, reset) = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        let stream = open(&runtime, &http2, Some(Duration::from_secs(1))).await;
        let (_, mut respond) = server.next(&runtime).await;
        let message = Bytes::from(vec![0; 100_000]);
        stream.send_msg(message.clone()).await.unwrap();
        let status = stream.send_msg(message).await.unwrap_err();
        let reset = poll_fn(|cx| respond.poll_reset(cx)).await;
        assert_eq!(stream.recv_msg().await, Err(status.clone()));
        (status, reset.unwrap())
    });
    assert_eq!(status, deadline_exceeded());
    assert_eq!(reset, Reason::CANCEL);
}

#[test]
fn test_client_stream_drop_resets_the_call() {
    let reset = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        let stream = open(&runtime, &http2, None).await;
        let (_, mut respond) = server.next(&runtime).await;
        drop(stream);
        poll_fn(|cx| respond.poll_reset(cx)).await.unwrap()
    });
    assert_eq!(reset, Reason::CANCEL);
}

#[test]
fn test_client_stream_recv_msg_wakes_the_sender_once_the_call_ends() {
    let status = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        let stream = Rc::new(open(&runtime, &http2, None).await);
        let (_, mut respond) = server.next(&runtime).await;
        let message = Bytes::from(vec![0; 100_000]);
        stream.send_msg(message.clone()).await.unwrap();
        let sending = {
            let stream = Rc::clone(&stream);
            runtime.spawn(async move { stream.send_msg(message).await })
        };
        runtime.sleep(Duration::from_millis(10)).await;
        let head = response(&[("content-type", "application/grpc"), ("grpc-status", "10")]);
        respond.send_response(head, true).unwrap();
        assert_eq!(stream.recv_msg().await.unwrap_err().code(), Code::Aborted);
        sending.await.unwrap_err()
    });
    assert_eq!(status.code(), Code::Aborted);
}

#[test]
fn test_client_stream_send_msg_wakes_the_receiver_once_the_call_ends() {
    let (sent, received) = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        let stream = Rc::new(open(&runtime, &http2, None).await);
        let (_, mut respond) = server.next(&runtime).await;
        let receiving = {
            let stream = Rc::clone(&stream);
            runtime.spawn(async move { stream.recv_msg().await })
        };
        let message = Bytes::from(vec![0; 100_000]);
        stream.send_msg(message.clone()).await.unwrap();
        let sending = stream.send_msg(message);
        let mut sending = pin!(sending);
        assert!(poll_once(sending.as_mut()).await.is_pending());
        let head = response(&[("content-type", "application/grpc")]);
        let mut send = respond.send_response(head, false).unwrap();
        send.send_data(Bytes::from_static(b"\0\0\0\0\x01a"), false)
            .unwrap();
        send.send_reset(Reason::CANCEL);
        (sending.await, receiving.await)
    });
    assert_eq!(sent.unwrap_err().code(), Code::Canceled);
    assert_eq!(received.unwrap_err().code(), Code::Canceled);
}

#[test]
fn test_client_stream_recv_msg_takes_a_message_longer_than_the_window() {
    let received = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        let stream = open(&runtime, &http2, None).await;
        let (_, mut respond) = server.next(&runtime).await;
        let head = response(&[("content-type", "application/grpc")]);
        let mut send = respond.send_response(head, false).unwrap();
        let message = Chunk::try_new(Bytes::from(vec![1; 200_000])).unwrap();
        let mut data = Vec::new();
        data.extend_from_slice(bytes::Buf::chunk(&message));
        data.extend_from_slice(&[1; 200_000]);
        let sending = runtime.spawn(async move {
            let mut data = Bytes::from(data);
            while !data.is_empty() {
                send.reserve_capacity(data.len());
                let capacity = poll_fn(|cx| send.poll_capacity(cx)).await.unwrap().unwrap();
                send.send_data(data.split_to(capacity.min(data.len())), false)
                    .unwrap();
            }
            send.send_trailers(headers(&[("grpc-status", "0")]))
                .unwrap();
        });
        let received = stream.recv_msg().await;
        sending.await;
        assert_eq!(stream.recv_msg().await, Ok(None));
        received
    });
    assert_eq!(received.unwrap().unwrap().len(), 200_000);
}

#[test]
fn test_client_stream_debug() {
    simulate(|runtime| async move {
        let (http2, _server) = pair(&runtime).await;
        let stream = open(&runtime, &http2, None).await;
        assert_eq!(format!("{stream:?}"), "ClientStream { deadline: None, .. }");
    });
}

#[test]
fn test_http2_open_fails_once_the_connection_broke() {
    let status = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        drop(server);
        until(&runtime, || http2.ended.get()).await;
        let uri = Uri::from_static("http://a:1/test.Fake/Unary");
        let opened = Rc::clone(&http2).open(&runtime, uri, HeaderMap::new(), None, None);
        opened.await.unwrap_err()
    });
    assert_eq!(status.code(), Code::Unavailable, "{status}");
}

#[test]
fn test_handshake_fails_on_a_broken_connection() {
    let status = simulate(|runtime| async move {
        let (client, server) = duplex(64);
        drop(server);
        handshake(&runtime, client).await.err().unwrap()
    });
    assert_eq!(status.code(), Code::Unavailable, "{status}");
}

#[test]
fn test_keepalive_fails_a_connection_whose_server_doesnt_answer() {
    simulate(|runtime| async move {
        let (client, mut server) = duplex(1 << 16);
        let http2 = handshake(&runtime, client).await.unwrap();
        server
            .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
            .await
            .unwrap();
        let reading = runtime.spawn(async move {
            let mut buf = vec![0; 1 << 16];
            while server.read(&mut buf).await.unwrap_or(0) > 0 {}
        });
        let expected = DEFAULT_GRPC_CLIENT_KEEP_ALIVE_TIME + DEFAULT_GRPC_CLIENT_KEEP_ALIVE_TIMEOUT;
        runtime.sleep(expected - Duration::from_millis(100)).await;
        assert!(!http2.ended.get());
        runtime.sleep(Duration::from_millis(200)).await;
        assert!(http2.ended.get());
        reading.await;
    });
}

#[test]
fn test_keepalive_keeps_a_connection_whose_server_answers() {
    simulate(|runtime| async move {
        let (http2, _server) = pair(&runtime).await;
        runtime.sleep(Duration::from_secs(60)).await;
        assert!(!http2.ended.get());
    });
}

#[test]
fn test_keepalive_waits_while_the_server_sends() {
    simulate(|runtime| async move {
        let (client, mut server) = duplex(1 << 16);
        let http2 = handshake(&runtime, client).await.unwrap();
        server
            .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
            .await
            .unwrap();
        let (mut read, mut write) = tokio::io::split(server);
        let reading = runtime.spawn(async move {
            let mut buf = vec![0; 1 << 16];
            while read.read(&mut buf).await.unwrap_or(0) > 0 {}
        });
        for _ in 0..30 {
            runtime.sleep(Duration::from_secs(2)).await;
            write
                .write_all(&[0, 0, 4, 8, 0, 0, 0, 0, 0, 0, 0, 0, 1])
                .await
                .unwrap();
            assert!(!http2.ended.get());
        }
        drop(write);
        drop(reading);
    });
}

#[test]
fn test_check_head() {
    let check = |status: u16, content_type: Option<&'static str>| {
        let mut headers = HeaderMap::new();
        if let Some(content_type) = content_type {
            headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        }
        check_head(StatusCode::from_u16(status).unwrap(), &headers).map_err(|s| s.code())
    };
    assert_eq!(check(200, Some("application/grpc")), Ok(()));
    assert_eq!(check(503, Some("application/grpc+proto")), Ok(()));
    for (status, code) in [
        (400, Code::Internal),
        (401, Code::Unauthenticated),
        (403, Code::PermissionDenied),
        (404, Code::Unimplemented),
        (429, Code::Unavailable),
        (502, Code::Unavailable),
        (503, Code::Unavailable),
        (504, Code::Unavailable),
        (500, Code::Unknown),
        (200, Code::Unknown),
    ] {
        assert_eq!(check(status, Some("text/plain")), Err(code), "{status}");
    }
    let status = check_head(StatusCode::NOT_FOUND, &HeaderMap::new()).unwrap_err();
    assert_eq!(
        status.message(),
        "unexpected HTTP status code received from server: 404 (Not Found); malformed header: \
         missing HTTP content-type"
    );
}

#[test]
fn test_reason_code() {
    for (reason, code) in [
        (Reason::NO_ERROR, Code::Internal),
        (Reason::PROTOCOL_ERROR, Code::Internal),
        (Reason::INTERNAL_ERROR, Code::Internal),
        (Reason::FLOW_CONTROL_ERROR, Code::ResourceExhausted),
        (Reason::SETTINGS_TIMEOUT, Code::Internal),
        (Reason::STREAM_CLOSED, Code::Internal),
        (Reason::FRAME_SIZE_ERROR, Code::Internal),
        (Reason::REFUSED_STREAM, Code::Unavailable),
        (Reason::CANCEL, Code::Canceled),
        (Reason::COMPRESSION_ERROR, Code::Internal),
        (Reason::CONNECT_ERROR, Code::Internal),
        (Reason::ENHANCE_YOUR_CALM, Code::ResourceExhausted),
        (Reason::INADEQUATE_SECURITY, Code::PermissionDenied),
        (Reason::HTTP_1_1_REQUIRED, Code::Internal),
        (Reason::from(42), Code::Unknown),
    ] {
        assert_eq!(reason_code(reason), code, "{reason:?}");
    }
}

#[test]
fn test_request_head() {
    let uri = Uri::from_static("http://a:1/test.Fake/Unary");
    let mut metadata = HeaderMap::new();
    metadata.insert("shard-id", HeaderValue::from_static("1"));
    let head = request_head(uri, metadata, Some(Duration::from_millis(1500)));
    assert_eq!(head.method(), Method::POST);
    let headers: Vec<_> = head
        .headers()
        .iter()
        .map(|(name, value)| format!("{name}={}", value.to_str().unwrap()))
        .collect();
    assert_eq!(
        headers,
        [
            "shard-id=1".to_owned(),
            "content-type=application/grpc".to_owned(),
            "te=trailers".to_owned(),
            format!("user-agent={USER_AGENT_VALUE}"),
            "grpc-timeout=1500000u".to_owned(),
        ]
    );
}

/// The unary method of [`Fake`], which echoes its request.
pub(crate) const UNARY: &str = "/test.Fake/Unary";
/// The method of [`Fake`] that echoes each message of its request.
const BIDI: &str = "/test.Fake/Bidi";
/// The method of [`Fake`] that never answers.
const HANG: &str = "/test.Fake/Hang";
/// The method of [`Fake`] that records the metadata of its request.
const METADATA: &str = "/test.Fake/Metadata";

/// What [`Fake`] answers to the checks of its health.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Health {
    Serving,
    NotServing,
    /// Fails this many checks, then serves.
    Failing(u32),
    /// Never answers.
    Blocking,
    /// Doesn't implement the checks.
    Unimplemented,
}

/// A service of the tests: the health service, and methods that answer as
/// their names say.
pub(crate) struct Fake {
    pub(crate) health: Cell<Health>,
    events: RefCell<Vec<String>>,
}

impl Fake {
    pub(crate) fn new() -> Rc<Fake> {
        Rc::new(Fake {
            health: Cell::new(Health::Serving),
            events: RefCell::default(),
        })
    }

    pub(crate) fn events(&self) -> Vec<String> {
        self.events.borrow().clone()
    }

    fn push(&self, event: &str) {
        self.events.borrow_mut().push(event.to_owned());
    }

    async fn serve(&self, mut call: Call<'_>) -> Result<(), Status> {
        let method = call.method().to_owned();
        match method.as_str() {
            HEALTH_CHECK => self.check(call).await,
            UNARY => {
                let message = call.requests.single().await?;
                call.responses.send(message).await
            }
            "/test.Fake/Fail" => {
                call.requests.single().await?;
                Err(ProtocolError::InvalidTerm.into())
            }
            "/test.Fake/Percent" => Err(Status::new(Code::Aborted, "100% \u{2713}")),
            "/test.Fake/Empty" => call.requests.single().await.map(drop),
            "/test.Fake/Twice" => {
                let message = call.requests.single().await?;
                call.responses.send(message.clone()).await?;
                call.responses.send(message).await
            }
            "/test.Fake/Collect" => {
                let mut key = Vec::new();
                while let Some(message) = call.requests.next().await? {
                    key.extend(decode::<GetRequest>(&message)?.key);
                }
                let response = GetRequest {
                    key,
                    ..Default::default()
                };
                call.responses.send(response.encode_to_bytes()).await
            }
            BIDI => {
                while let Some(message) = call.requests.next().await? {
                    call.responses.send(message).await?;
                }
                Ok(())
            }
            HANG => {
                let _ends = Ends(self, "hang ended");
                pending().await
            }
            METADATA => {
                let metadata = call.metadata();
                let value = |name| metadata.get(name).map(|value| value.to_str().unwrap());
                // Whether the timeout decodes, and is at most the 60 s of the call
                let timeout = value("grpc-timeout")
                    .map(|timeout| decode_timeout(timeout.as_bytes()))
                    .map(|timeout| {
                        timeout.is_some_and(|timeout| timeout <= Duration::from_secs(60))
                    });
                let seen = format!(
                    "{:?} {:?} {:?}",
                    value("shard-id"),
                    value("instance-id"),
                    timeout,
                );
                self.push(&seen);
                call.requests.single().await?;
                call.responses.send(Bytes::new()).await
            }
            _ => Err(Status::new(
                Code::Unimplemented,
                format!("unknown method {method}"),
            )),
        }
    }

    async fn check(&self, mut call: Call<'_>) -> Result<(), Status> {
        decode::<HealthCheckRequest>(&call.requests.single().await?)?;
        let status = match self.health.get() {
            Health::Serving => ServingStatus::SERVING,
            Health::NotServing => ServingStatus::NOT_SERVING,
            Health::Failing(0) => {
                self.health.set(Health::Serving);
                ServingStatus::SERVING
            }
            Health::Failing(left) => {
                self.health.set(Health::Failing(left - 1));
                return Err(Status::new(Code::DeadlineExceeded, "health check too slow"));
            }
            Health::Blocking => {
                self.push("check");
                let _ends = Ends(self, "check ended");
                return pending().await;
            }
            Health::Unimplemented => {
                return Err(Status::new(Code::Unimplemented, "unknown service"));
            }
        };
        let response = HealthCheckResponse {
            status: status.into(),
            ..Default::default()
        };
        call.responses.send(response.encode_to_bytes()).await
    }
}

impl Service for Fake {
    async fn call<'a>(&'a self, call: Call<'a>) -> Status {
        match self.serve(call).await {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(status) => status,
        }
    }
}

/// Records an event when dropped.
struct Ends<'a>(&'a Fake, &'static str);

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        self.0.push(self.1);
    }
}

/// Runs `test` on a runtime of compio's.
pub(crate) fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    logging(|| Runtime::block_on_compio(test).unwrap());
}

/// Runs `run` with the logs, from the debug level, going nowhere: so that
/// they are written.
pub(crate) fn logging<T>(run: impl FnOnce() -> T) -> T {
    // As in the tests of the listener: with a second subscriber, each log
    // asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(io::sink)
        .finish();
    tracing::subscriber::with_default(subscriber, run)
}

/// Starts a server of `fake` on a port of 127.0.0.1.
pub(crate) async fn start(runtime: &Runtime, fake: &Rc<Fake>) -> GrpcServer {
    let started =
        GrpcServer::start(runtime, "test", "127.0.0.1:0", Rc::clone(fake), None, None).await;
    started.unwrap()
}

/// Starts a server of a new [`Fake`], and a connection to it.
async fn serve(runtime: &Runtime) -> (ServerOf, Rc<Connection>) {
    let fake = Fake::new();
    let server = start(runtime, &fake).await;
    let connection = connect(runtime, &format!("127.0.0.1:{}", server.port()));
    (ServerOf(server, fake), connection)
}

/// A server, and its fake.
struct ServerOf(GrpcServer, Rc<Fake>);

impl ServerOf {
    async fn close(self) {
        self.0.close().await;
    }
}

fn server_fake(server: &ServerOf) -> Rc<Fake> {
    Rc::clone(&server.1)
}

/// A connection to `target`, whose failure does nothing.
fn connect(runtime: &Runtime, target: &str) -> Rc<Connection> {
    Connection::new(
        runtime,
        target,
        None,
        None,
        Rc::new(|_| {}),
        Rc::new(TcpDialer),
    )
    .unwrap()
}

/// A connection to `target` on the in-tree transport, which a simulation's
/// dialers use, whose failure does nothing.
fn connect_in_tree(runtime: &Runtime, target: &str) -> Rc<Connection> {
    let dialer = Rc::new(InTreeTcp);
    Connection::new(runtime, target, None, None, Rc::new(|_| {}), dialer).unwrap()
}

/// Calls `method` of [`Fake`] with an empty request.
async fn invoke(connection: &Rc<Connection>, method: &str) -> Result<Bytes, Status> {
    connection
        .invoke(method, Bytes::new(), HeaderMap::new(), None)
        .await
}

/// A port of 127.0.0.1 that nothing listens on.
fn free_port() -> u16 {
    StdListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Waits until `done`, for 10 s at most.
pub(crate) async fn until(runtime: &Runtime, mut done: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if done() {
            return;
        }
        runtime.sleep(Duration::from_millis(1)).await;
    }
    panic!("not done after 10 s");
}

/// Polls `future` once.
async fn poll_once<F: Future + Unpin>(mut future: F) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(Pin::new(&mut future).poll(cx))).await
}

/// Runs `test` in a simulation.
fn simulate<F: Future>(test: impl FnOnce(Runtime) -> F) -> F::Output {
    let simulation = Simulation::new(0);
    logging(|| simulation.block_on(test(simulation.runtime())))
}

/// A call that a server of h2's accepted.
type RawCall = (Request<RecvStream>, SendResponse<Bytes>);

/// A response of a server, its trailers, its data, and the status that a
/// client reads from them.
type Case = (
    &'static str,
    Response<()>,
    Option<HeaderMap>,
    &'static [u8],
    Status,
);

/// The calls that a server of h2's, driven by a task of its own, accepted.
struct RawServer {
    calls: Rc<RefCell<VecDeque<RawCall>>>,
    _task: JoinHandle<()>,
}

impl RawServer {
    async fn next(&self, runtime: &Runtime) -> RawCall {
        until(runtime, || !self.calls.borrow().is_empty()).await;
        self.calls.borrow_mut().pop_front().unwrap()
    }
}

/// An HTTP/2 connection of the client to a server of h2's, in memory.
async fn pair(runtime: &Runtime) -> (Rc<Http2>, RawServer) {
    let (client, server) = duplex(1 << 20);
    let accepted = runtime.spawn(h2::server::handshake(server));
    let http2 = Rc::new(handshake(runtime, client).await.unwrap());
    let mut connection: h2::server::Connection<DuplexStream, Bytes> = accepted.await.unwrap();
    let calls = Rc::new(RefCell::new(VecDeque::new()));
    let task = {
        let calls = Rc::clone(&calls);
        runtime.spawn(async move {
            while let Some(Ok(call)) = connection.accept().await {
                calls.borrow_mut().push_back(call);
            }
        })
    };
    (http2, RawServer { calls, _task: task })
}

/// Opens a stream on `http2`, with `timeout`.
async fn open(runtime: &Runtime, http2: &Rc<Http2>, timeout: Option<Duration>) -> ClientStream {
    let uri = Uri::from_static("http://a:1/test.Fake/Unary");
    let deadline = timeout.map(|timeout| runtime.now() + timeout);
    let opened = Rc::clone(http2).open(runtime, uri, HeaderMap::new(), deadline, None);
    ClientStream {
        inner: StreamInner::H2(Box::new(opened.await.unwrap())),
    }
}

/// A response with `fields`.
fn response(fields: &[(&'static str, &'static str)]) -> Response<()> {
    let mut response = Response::new(());
    *response.headers_mut() = headers(fields);
    response
}

fn headers(fields: &[(&'static str, &'static str)]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for &(name, value) in fields {
        headers.append(name, HeaderValue::from_static(value));
    }
    headers
}

#[test]
fn test_client_stream_send_msg_returns_the_server_reset_once_it_arrived() {
    let status = simulate(|runtime| async move {
        let (http2, server) = pair(&runtime).await;
        let stream = open(&runtime, &http2, None).await;
        let (_, mut respond) = server.next(&runtime).await;
        respond.send_reset(Reason::CANCEL);
        runtime.sleep(Duration::from_millis(10)).await;
        stream.send_msg(Bytes::from_static(b"a")).await.unwrap_err()
    });
    assert_eq!(status.code(), Code::Canceled);
}

/// The options of a server's TLS, with a certificate of `ca` for `name`.
fn server_tls(dir: &TempDir, ca: &Authority, name: &str) -> TlsOptions {
    let (cert, key) = ca.issue("server", &[name]);
    TlsOptions {
        cert_file: dir.write("server-cert.pem", &cert),
        key_file: dir.write("server-key.pem", &key),
        ..TlsOptions::default()
    }
}

/// Starts a server of `fake` with the TLS of `options`.
async fn tls_server(runtime: &Runtime, fake: &Rc<Fake>, options: TlsOptions) -> TlsServer {
    let tls = options.try_into_server_tls_conf().unwrap().unwrap();
    let acceptor = compio_tls::TlsAcceptor::from(tls);
    let listener = compio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepting = {
        let (runtime, fake) = (runtime.clone(), Rc::clone(fake));
        runtime.clone().spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let Ok(stream) = acceptor.accept(stream).await else {
                    continue;
                };
                let io = TlsIo::new(stream);
                let serving = serve_connection(runtime.clone(), io, Rc::clone(&fake), pending());
                runtime.spawn(serving).detach();
            }
        })
    };
    TlsServer {
        port,
        _accepting: accepting,
    }
}

/// A server of TLS, which serves until dropped.
struct TlsServer {
    port: u16,
    _accepting: JoinHandle<()>,
}

impl TlsServer {
    fn port(&self) -> u16 {
        self.port
    }
}

/// A connection to `server` with the TLS of `options`.
fn connect_tls(runtime: &Runtime, server: &TlsServer, options: TlsOptions) -> Rc<Connection> {
    let tls = options.try_into_client_tls_conf().unwrap();
    let target = format!("127.0.0.1:{}", server.port());
    Connection::new(
        runtime,
        &target,
        tls,
        None,
        Rc::new(|_| {}),
        Rc::new(TcpDialer),
    )
    .unwrap()
}

/// A dialer that serves each connection with a [`Fake`] in memory, or dials the
/// address that its name resolves to over TCP, and notes the addresses it
/// dialed.
pub(crate) struct MemoryDialer {
    runtime: Runtime,
    dials: RefCell<Vec<String>>,
    pub(crate) refuse: Cell<bool>,
    resolved: RefCell<Option<String>>,
}

impl MemoryDialer {
    pub(crate) fn new(runtime: &Runtime) -> Rc<MemoryDialer> {
        Rc::new(MemoryDialer {
            runtime: runtime.clone(),
            dials: RefCell::default(),
            refuse: Cell::new(false),
            resolved: RefCell::default(),
        })
    }

    pub(crate) fn dials(&self) -> Vec<String> {
        self.dials.borrow().clone()
    }

    pub(crate) fn resolve_to(&self, address: String) {
        *self.resolved.borrow_mut() = Some(address);
    }
}

impl Dialer for MemoryDialer {
    fn dial(&self, address: &str, tls: Option<ClientTlsConfig>) -> Dialed {
        self.dials.borrow_mut().push(address.to_owned());
        if self.refuse.get() {
            return Box::pin(async { Err(Status::new(Code::Unavailable, "refused")) });
        }
        if let Some(address) = self.resolved.borrow().as_deref() {
            return InTreeTcp.dial(address, tls);
        }
        let (client, server) = duplex(1 << 16);
        let runtime = self.runtime.clone();
        let serving = serve_connection(runtime.clone(), server, Fake::new(), pending());
        self.runtime
            .spawn(async move {
                let _ = serving.await;
            })
            .detach();
        Box::pin(async move { Ok(Box::new(client) as Box<dyn Io>) })
    }
}

/// Plain TCP on the in-tree h2 transport, which a simulation's dialers use:
/// without grpc-compio's endpoint, and without TLS, as they have none.
struct InTreeTcp;

impl Dialer for InTreeTcp {
    fn dial(&self, address: &str, tls: Option<ClientTlsConfig>) -> Dialed {
        assert!(tls.is_none(), "the in-tree transport has no TLS");
        let address = address.to_owned();
        Box::pin(async move {
            let stream = compio::net::TcpStream::connect(&address).await;
            let stream =
                stream.map_err(|error| Status::new(Code::Unavailable, error.to_string()))?;
            Ok(Box::new(crate::rpc::tcp::TcpIo::new(stream)) as Box<dyn Io>)
        })
    }
}

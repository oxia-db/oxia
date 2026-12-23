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

use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue};
use oxia_proto::grpc::health::v1::HealthCheckRequest;
use oxia_proto::io::oxia::proto::v1::GetRequest;

use super::fixtures::*;
use crate::connection::{Connection, GenericClientStream};
use crate::metadata::MetadataValueSupplier;
use oxia_error::Code;
use oxia_error::ProtocolError;
use oxia_metrics::grpc::RpcType;
use oxia_tls::ClientTlsConfig;

#[test]
fn test_connection_invoke_returns_the_response() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        let message = Bytes::from(vec![7; 1 << 20]);
        let response = connection
            .invoke(UNARY, message.clone(), HeaderMap::new(), None)
            .await;
        assert_eq!(response.unwrap(), message);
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
        assert_eq!(status.code(), Code::Aborted);
        assert_eq!(status.message(), "100% \u{2713}");
        let status = invoke(&connection, "/test.Fake/Unknown").await.unwrap_err();
        assert_eq!(status.code(), Code::Unimplemented);
        server.close().await;
    });
}

#[test]
fn test_connection_invoke_fails_without_a_single_response() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
        for method in ["/test.Fake/Empty", "/test.Fake/Twice"] {
            let status = invoke(&connection, method).await.unwrap_err();
            assert_eq!(status.code(), Code::Internal, "{method}");
            assert!(
                status.message().starts_with("cardinality violation"),
                "{status}"
            );
        }
        server.close().await;
    });
}

#[test]
fn test_connection_invoke_fails_with_unavailable_when_dial_fails() {
    run(|runtime| async move {
        let connection = connect(&runtime, "127.0.0.1:1");
        let status = invoke(&connection, UNARY).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status}");
        assert!(status.message().contains("127.0.0.1:1"), "{status}");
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
        let fake = Rc::clone(&server.1);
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
            assert_eq!(stream.recv_msg().await.unwrap(), Some(message(i)), "{i}");
        }
        assert_eq!(stream.recv_msg().await.unwrap(), None);
        sending.await;
        server.close().await;
    });
}

/// A handler that doesn't read holds its client back at the window of 65,535
/// bytes that Oxia's servers set (routing §8), where grpc-compio's own is
/// 1 MiB.
#[test]
fn test_connection_new_stream_holds_back_a_sender_that_the_server_doesnt_read() {
    run(|runtime| async move {
        const WINDOW: usize = 65_535;
        let (server, connection) = serve(&runtime).await;
        let stream = connection
            .new_stream(HANG, RpcType::BidiStream, HeaderMap::new(), None)
            .await
            .unwrap();
        let mut sent = 0;
        let message = Bytes::from(vec![0; 16 * 1024]);
        while let Ok(taken) = runtime
            .timeout(Duration::from_millis(200), stream.send_msg(message.clone()))
            .await
        {
            taken.unwrap();
            sent += message.len();
            // The client buffers what it takes past the window: less than
            // another window
            assert!(
                sent < 2 * WINDOW,
                "the window doesn't hold the sender back: it sent {sent} bytes"
            );
        }
        drop(stream);
        let fake = Rc::clone(&server.1);
        until(&runtime, || {
            fake.events().contains(&"hang ended".to_owned())
        })
        .await;
        server.close().await;
    });
}

/// A burst of thousands of small messages on one stream, with the windows of
/// 65,535 bytes that Oxia's servers and clients both set, reaches a handler
/// slower than its client whole, and the connection stays: grpc-go takes such
/// a burst. grpc-compio 0.8.1's server ended the connection with h2's GOAWAY
/// `too_many_data_frames` (grpc-compio#152, fixed in 0.8.2).
#[test]
fn test_connection_new_stream_takes_a_burst_of_small_messages() {
    run(|runtime| async move {
        const MESSAGES: usize = 5_000;
        let (server, connection) = serve(&runtime).await;
        let stream = connection
            .new_stream(COUNT, RpcType::ClientStream, HeaderMap::new(), None)
            .await
            .unwrap();
        for i in 0..MESSAGES {
            let message = Bytes::copy_from_slice(&(i as u32).to_be_bytes());
            stream.send_msg(message).await.unwrap();
        }
        stream.close_send();
        let counted = Bytes::from(MESSAGES.to_string());
        assert_eq!(stream.recv_msg().await.unwrap(), Some(counted));
        assert_eq!(stream.recv_msg().await.unwrap(), None);
        let message = Bytes::from_static(b"after");
        let answered = connection
            .invoke(UNARY, message.clone(), HeaderMap::new(), None)
            .await;
        assert_eq!(answered.unwrap(), message);
        server.close().await;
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
        assert_eq!(response.unwrap(), message);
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
        let connection =
            Connection::new(&runtime, &target, None, Some(supplier), Rc::new(|_| {})).unwrap();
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
        let supplier: MetadataValueSupplier =
            Rc::new(|| HashMap::from([("bad key".to_owned(), String::new())]));
        let connection = Connection::new(
            &runtime,
            "127.0.0.1:1",
            None,
            Some(supplier),
            Rc::new(|_| {}),
        )
        .unwrap();
        let status = invoke(&connection, UNARY).await.unwrap_err();
        assert_eq!(status.code(), Code::Internal);
    });
}

#[test]
fn test_connection_new_rejects_malformed_targets() {
    // A target of TLS takes the system's authorities, which a process reads
    // from its disk once: before the simulation, which has no such disk
    let _ = ClientTlsConfig::system();
    run(|runtime| async move {
        for target in [
            "%zz://invalid",
            "localhost",
            "user@localhost:1",
            "tls://localhost",
        ] {
            let status =
                Connection::new(&runtime, target, None, None, Rc::new(|_| {})).unwrap_err();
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
            crate::grpc_server::GrpcServer::start(&runtime, "test", &target, fake, None, None)
                .await
                .unwrap();
        until_answered(&runtime, &connection).await;
        server.close().await;
    });
}

#[test]
fn test_generic_client_stream_recv_fails_on_a_message_that_doesnt_decode() {
    run(|runtime| async move {
        let (server, connection) = serve(&runtime).await;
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
        assert_eq!(
            format!("{:?}", stream.recv().await.unwrap_err()),
            format!("{status:?}")
        );
        assert_eq!(
            format!("{:?}", stream.send(&request).await.unwrap_err()),
            format!("{status:?}")
        );
        stream.close_send();
        assert!(format!("{stream:?}").starts_with("ClientStream"));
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
        assert_eq!(stream.recv().await.unwrap(), None);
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

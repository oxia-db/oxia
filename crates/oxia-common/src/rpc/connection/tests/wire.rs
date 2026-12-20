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

//! The tests of the responses that aren't a server of gRPC's usual ones, from
//! a server of HTTP/2 that the test writes frame by frame: the code of each
//! is grpc-go 1.83's, at the same point, but where D46 takes gRPC C++'s.

use compio::io::{AsyncReadExt, AsyncWriteExt};
use compio::net::{TcpListener, TcpStream};
use oxia_runtime::{JoinHandle, Runtime};

use super::fixtures::*;
use crate::rpc::grpc::Code;

/// A response that ends without `grpc-status` fails the call with `Unknown`,
/// as grpc-go reads it.
#[test]
fn test_connection_invoke_reads_a_missing_grpc_status_as_unknown() {
    run(|runtime| async move {
        let fields = [(":status", "200"), ("content-type", "application/grpc")];
        let (target, _server) = answer_with(&runtime, headers(&fields)).await;
        let status = invoke(&connect(&runtime, &target), UNARY)
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unknown, "{status}");
    });
}

/// A `grpc-status` that isn't a code of 32 bits fails the call with
/// `Internal`, as gRPC C++ fails it, where grpc-go gives `Unknown`. D46 takes
/// C++'s code here: only a malformed response from a server gets it, and no
/// server of Oxia's sends one (grpc-compio#141).
#[test]
fn test_connection_invoke_reads_a_malformed_grpc_status_as_internal() {
    run(|runtime| async move {
        for value in ["abc", "", "2147483648", "-1"] {
            let fields = [
                (":status", "200"),
                ("content-type", "application/grpc"),
                ("grpc-status", value),
            ];
            let (target, _server) = answer_with(&runtime, headers(&fields)).await;
            let status = invoke(&connect(&runtime, &target), UNARY)
                .await
                .unwrap_err();
            assert_eq!(status.code(), Code::Internal, "{value:?}: {status}");
        }
    });
}

/// A call that the server resets with `FLOW_CONTROL_ERROR` fails with
/// `Internal`, as gRPC C++ and the table of the HTTP/2 spec map it, where
/// grpc-go gives `ResourceExhausted`. D46 takes C++'s code here: only a server
/// that breaks HTTP/2's flow control sends that reset, and no server of
/// Oxia's does (grpc-compio#142).
#[test]
fn test_connection_invoke_reads_a_flow_control_reset_as_internal() {
    run(|runtime| async move {
        // RST_STREAM of stream 1, FLOW_CONTROL_ERROR
        let reset = vec![0, 0, 4, 3, 0, 0, 0, 0, 1, 0, 0, 0, 3];
        let (target, _server) = answer_with(&runtime, reset).await;
        let status = invoke(&connect(&runtime, &target), UNARY)
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Internal, "{status}");
    });
}

/// A response with an HTTP status other than 200 and no `grpc-status` fails
/// with the code of its HTTP status, as gRPC C++ maps it, even with gRPC's
/// content type, where grpc-go reads such a response as gRPC's and gives
/// `Unknown`. D46 takes C++'s codes here: only an abnormal response, as from
/// a proxy, gets them, and no server of Oxia's sends one (grpc-compio#143).
#[test]
fn test_connection_invoke_maps_the_http_status_of_a_grpc_response() {
    run(|runtime| async move {
        for (http_status, code) in [
            ("400", Code::Internal),
            ("401", Code::Unauthenticated),
            ("403", Code::PermissionDenied),
            ("404", Code::Unimplemented),
            ("429", Code::Unavailable),
            ("503", Code::Unavailable),
            ("500", Code::Unknown),
        ] {
            let fields = [
                (":status", http_status),
                ("content-type", "application/grpc"),
            ];
            let (target, _server) = answer_with(&runtime, headers(&fields)).await;
            let status = invoke(&connect(&runtime, &target), UNARY)
                .await
                .unwrap_err();
            assert_eq!(status.code(), code, "{http_status}: {status}");
        }
    });
}

/// A HEADERS frame of stream 1 that ends it, with `fields` as literals of
/// HPACK that aren't indexed.
fn headers(fields: &[(&str, &str)]) -> Vec<u8> {
    let mut block = Vec::new();
    for (name, value) in fields {
        block.push(0);
        for part in [name, value] {
            block.push(u8::try_from(part.len()).unwrap());
            block.extend_from_slice(part.as_bytes());
        }
    }
    let len = u32::try_from(block.len()).unwrap().to_be_bytes();
    // HEADERS, with END_STREAM and END_HEADERS, of stream 1
    let mut frame = vec![len[1], len[2], len[3], 1, 5, 0, 0, 0, 1];
    frame.extend_from_slice(&block);
    frame
}

/// A server of HTTP/2 on a port of 127.0.0.1, whose target it returns, that
/// answers the first call of each connection, on stream 1, with `frames`,
/// once the client has opened it.
async fn answer_with(runtime: &Runtime, frames: Vec<u8>) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
    let task_runtime = runtime.clone();
    let serving = runtime.spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            task_runtime.spawn(answer(stream, frames.clone())).detach();
        }
    });
    (target, serving)
}

/// Answers the first call on `stream` with `frames`: after the client's
/// preface, an empty SETTINGS, the ACK of the client's, and `frames` once the
/// HEADERS of stream 1 arrive; then reads until the client goes.
async fn answer(mut stream: TcpStream, frames: Vec<u8>) {
    let preface = vec![0; 24];
    if stream.read_exact(preface).await.0.is_err() {
        return;
    }
    let settings = [[0, 0, 0, 4, 0, 0, 0, 0, 0], [0, 0, 0, 4, 1, 0, 0, 0, 0]].concat();
    if stream.write_all(settings).await.0.is_err() {
        return;
    }
    let mut answered = false;
    loop {
        let (read, head) = stream.read_exact(vec![0; 9]).await.into();
        if read.is_err() {
            return;
        }
        let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
        if len > 0 && stream.read_exact(vec![0; len]).await.0.is_err() {
            return;
        }
        let stream_id = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff;
        if head[3] == 1 && stream_id == 1 && !answered {
            answered = true;
            if stream.write_all(frames.clone()).await.0.is_err() {
                return;
            }
        }
    }
}

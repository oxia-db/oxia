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
use std::error::Error as _;
use std::future::pending;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Wake;
use std::time::Duration;

use h2::client::{ResponseFuture, SendRequest};
use http::{Method, Uri};
use oxia_runtime::{JoinHandle, Simulation};
use tokio::io::{AsyncWriteExt, duplex};

use super::*;
use crate::constant;
use crate::rpc::grpc::MAX_SEND_MESSAGE_LEN;

/// The seeds of the simulations that the tests run in.
const SEEDS: Range<u64> = 0..4;

/// A pause of the client's, as the Go oracle's.
const PAUSE: Duration = Duration::from_millis(200);

/// The status of a call that succeeded, as a client of gRPC's reads it.
pub(super) const OK: &str = r#"grpc-status="0" grpc-message="""#;

/// The calls that the Go oracle scripted, frame by frame, and what grpc-go
/// 1.85's server sent back, in the oracle's log, with the Rust server's texts
/// (D46): `|` marks the end of a pause of the client's.
#[test]
fn test_serve_connection_answers_as_grpc_go() {
    for seed in SEEDS {
        for (name, steps, expected) in go_calls() {
            let log = simulate(seed, |runtime| async move {
                play(&runtime, &Echo::new(&runtime), steps).await
            });
            assert_eq!(log, expected, "{name}, seed {seed}");
        }
    }
}

#[rustfmt::skip]
fn go_calls() -> Vec<(&'static str, Vec<Step>, &'static str)> {
    let over = 256 * 1024 * 1024 + 1;
    vec![
        ("unary ok",
         vec![call("/test.Echo/Unary", false), send(msg("hi"), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc"] DATA[00000000040a026869] HEADERS[grpc-status="0" grpc-message="" END_STREAM] |"#),
        ("unary no message",
         vec![call("/test.Echo/Unary", false), send(vec![], true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="13" grpc-message="no request message, where the method takes one" END_STREAM] |"#),
        ("unary no message, end on headers",
         vec![call("/test.Echo/Unary", true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="13" grpc-message="no request message, where the method takes one" END_STREAM] |"#),
        ("unary two messages",
         vec![call("/test.Echo/Unary", false), send([msg("a"), msg("b")].concat(), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="13" grpc-message="more than one request message, where the method takes one" END_STREAM] |"#),
        ("unary two messages, no end",
         vec![call("/test.Echo/Unary", false), send([msg("a"), msg("b")].concat(), false), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="13" grpc-message="more than one request message, where the method takes one" END_STREAM] RST_STREAM[NO_ERROR] |"#),
        ("unary waits for the half-close",
         vec![call("/test.Echo/Unary", false), send(msg("hi"), false), Pause, send(vec![], true), Pause],
         r#"| HEADERS[:status="200" content-type="application/grpc"] DATA[00000000040a026869] HEADERS[grpc-status="0" grpc-message="" END_STREAM] |"#),
        ("unary partial message",
         vec![call("/test.Echo/Unary", false), send(frame(0, 10, b"abc"), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="13" grpc-message="the request ends in the middle of a message" END_STREAM] |"#),
        ("unary partial prefix",
         vec![call("/test.Echo/Unary", false), send(vec![0, 0, 0], true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="13" grpc-message="the request ends in the middle of a message" END_STREAM] |"#),
        ("unary over the limit, open",
         vec![call("/test.Echo/Unary", false), send(frame(0, over, b""), false), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="8" grpc-message="message of 268435457 bytes is over the limit of 268435456 bytes" END_STREAM] RST_STREAM[NO_ERROR] |"#),
        ("unary over the limit, end",
         vec![call("/test.Echo/Unary", false), send(frame(0, over, b""), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="8" grpc-message="message of 268435457 bytes is over the limit of 268435456 bytes" END_STREAM] |"#),
        ("unary compressed",
         vec![call("/test.Echo/Unary", false), send(frame(1, 1, &[0]), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="13" grpc-message="compressed message on a call with no encoding" END_STREAM] |"#),
        ("unary format 2",
         vec![call("/test.Echo/Unary", false), send(frame(2, 1, &[0]), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="13" grpc-message="unknown message format 2" END_STREAM] |"#),
        ("unary second message over the limit",
         vec![call("/test.Echo/Unary", false), send([msg("a"), frame(0, over, b"")].concat(), false), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="8" grpc-message="message of 268435457 bytes is over the limit of 268435456 bytes" END_STREAM] RST_STREAM[NO_ERROR] |"#),
        ("unary second message partial",
         vec![call("/test.Echo/Unary", false), send([msg("a"), frame(0, 10, b"abc")].concat(), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="13" grpc-message="the request ends in the middle of a message" END_STREAM] |"#),
        ("server stream ok",
         vec![call("/test.Echo/ServerStream", false), send(msg("hi"), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc"] DATA[00000000040a026869] DATA[00000000040a026869] HEADERS[grpc-status="0" grpc-message="" END_STREAM] |"#),
        ("server stream empty ok",
         vec![call("/test.Echo/Empty", false), send(msg("hi"), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="0" grpc-message="" END_STREAM] |"#),
        ("server stream fails late",
         vec![call("/test.Echo/Fail", false), send(msg("hi"), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc"] DATA[00000000040a026869] HEADERS[grpc-status="10" grpc-message="late" END_STREAM] |"#),
        ("details, trailers only",
         vec![call("/test.Echo/NotInitialized", true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="14" grpc-message="oxia: server not initialized yet" grpc-status-details-bin="CA4SIG94aWE6IHNlcnZlciBub3QgaW5pdGlhbGl6ZWQgeWV0GkYKKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SGgoPTk9UX0lOSVRJQUxJWkVEEgdveGlhLmlv" END_STREAM] |"#),
        ("details, after a message",
         vec![call("/test.Echo/NotInitializedLate", false), send(msg("hi"), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc"] DATA[00000000040a026869] HEADERS[grpc-status="14" grpc-message="oxia: server not initialized yet" grpc-status-details-bin="CA4SIG94aWE6IHNlcnZlciBub3QgaW5pdGlhbGl6ZWQgeWV0GkYKKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SGgoPTk9UX0lOSVRJQUxJWkVEEgdveGlhLmlv" END_STREAM] |"#),
        ("bidi echo",
         vec![call("/test.Echo/Bidi", false), send(msg("a"), false), Pause, send(msg("b"), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc"] DATA[00000000030a0161] | DATA[00000000030a0162] HEADERS[grpc-status="0" grpc-message="" END_STREAM] |"#),
        ("bidi echo, no messages",
         vec![call("/test.Echo/Bidi", true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="0" grpc-message="" END_STREAM] |"#),
        ("bidi partial at end",
         vec![call("/test.Echo/Bidi", false), send([msg("a"), frame(0, 10, b"abc")].concat(), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc"] DATA[00000000030a0161] HEADERS[grpc-status="13" grpc-message="the request ends in the middle of a message" END_STREAM] |"#),
        ("bidi over the limit, handler returns its own",
         vec![call("/test.Echo/BidiIgnoreErr", false), send(frame(0, over, b""), false), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="8" grpc-message="message of 268435457 bytes is over the limit of 268435456 bytes" END_STREAM] RST_STREAM[NO_ERROR] |"#),
        ("bidi compressed, handler returns its own",
         vec![call("/test.Echo/BidiIgnoreErr", false), send(frame(1, 1, &[0]), false), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="13" grpc-message="compressed message on a call with no encoding" END_STREAM] RST_STREAM[NO_ERROR] |"#),
        ("deadline mid-call",
         vec![timed("/test.Echo/Hang", false), Pause],
         r#"RST_STREAM[CANCEL] |"#),
        ("deadline mid-call, half-closed",
         vec![timed("/test.Echo/Hang", true), Pause],
         r#"RST_STREAM[CANCEL] |"#),
        ("deadline after headers",
         vec![timed("/test.Echo/HangAfterHeaders", false), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc"] DATA[0000000000] RST_STREAM[CANCEL] |"#),
        ("client reset mid-call",
         vec![call("/test.Echo/Hang", false), Pause, Reset, Pause],
         r#"| (client RST_STREAM[CANCEL]) |"#),
        ("client reset after headers",
         vec![call("/test.Echo/HangAfterHeaders", false), Pause, Reset, Pause],
         r#"HEADERS[:status="200" content-type="application/grpc"] DATA[0000000000] | (client RST_STREAM[CANCEL]) |"#),
    ]
}

/// The calls that the oracle didn't script, as the Rust server answers them:
/// refused, with a content type of the request echoed, to methods that the
/// service doesn't know, or with messages that the service polls with wakers
/// of their own.
#[test]
fn test_serve_connection_answers() {
    for seed in SEEDS {
        for (name, steps, expected) in calls() {
            let log = simulate(seed, |runtime| async move {
                play(&runtime, &Echo::new(&runtime), steps).await
            });
            assert_eq!(log, expected, "{name}, seed {seed}");
        }
    }
}

#[rustfmt::skip]
fn calls() -> Vec<(&'static str, Vec<Step>, &'static str)> {
    let text = |end| headers(grpc_request("/test.Echo/Unary", &[("content-type", "text/plain")]), end);
    let proto = |fields: &[_]| grpc_request("/test.Echo/Unary", &[&[("content-type", "application/grpc+proto")], fields].concat());
    vec![
        ("not gRPC, open",
         vec![text(false), Pause],
         r#"HEADERS[:status="415" content-type="application/grpc" grpc-status="3" grpc-message="content-type \"text/plain\" is not gRPC's" END_STREAM] RST_STREAM[NO_ERROR] |"#),
        ("not gRPC, end",
         vec![text(true), Pause],
         r#"HEADERS[:status="415" content-type="application/grpc" grpc-status="3" grpc-message="content-type \"text/plain\" is not gRPC's" END_STREAM] |"#),
        ("+proto",
         vec![headers(proto(&[]), false), send(msg("hi"), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc+proto"] DATA[00000000040a026869] HEADERS[grpc-status="0" grpc-message="" END_STREAM] |"#),
        ("+proto, refused",
         vec![headers(proto(&[("grpc-timeout", "0S")]), false), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc+proto" grpc-status="4" grpc-message="deadline exceeded before the call started" END_STREAM] RST_STREAM[NO_ERROR] |"#),
        ("unknown method",
         vec![call("/test.Echo/Unknown", true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="12" grpc-message="unknown method /test.Echo/Unknown" END_STREAM] |"#),
        ("a query in the path",
         vec![call("/test.Echo/Unary?x=1", true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="12" grpc-message="unknown method /test.Echo/Unary?x=1" END_STREAM] |"#),
        ("a status message to encode",
         vec![call("/test.Echo/Percent", true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="10" grpc-message="100%25 %E2%9C%93" END_STREAM] |"#),
        ("a response message too large, which the handler ignores",
         vec![call("/test.Echo/Huge", true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="8" grpc-message="message of 2147483643 bytes is over the limit of 2147483642 bytes" END_STREAM] |"#),
        ("a unary read that fails, which the handler ignores",
         vec![call("/test.Echo/UnaryIgnoreErr", true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="13" grpc-message="no request message, where the method takes one" END_STREAM] |"#),
        ("a read that fails, then a send: the first failure ends the call",
         vec![call("/test.Echo/FailTwice", false), send(frame(1, 1, &[0]), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc" grpc-status="13" grpc-message="compressed message on a call with no encoding" END_STREAM] |"#),
        ("echo polled with wakers of its own",
         vec![call("/test.Echo/Woken", false), send(msg("a"), false), Pause, send(msg("b"), true), Pause],
         r#"HEADERS[:status="200" content-type="application/grpc"] DATA[00000000030a0161] | DATA[00000000030a0162] HEADERS[grpc-status="0" grpc-message="" END_STREAM] |"#),
    ]
}

/// A call that ends before its handler does drops the handler: when its
/// deadline passes, before or after the headers of the response, when the
/// client resets it, before or after the end of the request, or at once
/// when a read fails.
#[test]
fn test_serve_connection_drops_the_handler_of_a_call_that_ends() {
    let over = frame(0, 256 * 1024 * 1024 + 1, b"");
    #[rustfmt::skip]
    let calls = [
        (vec![timed("/test.Echo/Hang", false), Pause], vec!["hang ended"]),
        (vec![timed("/test.Echo/HangAfterHeaders", true), Pause], vec!["hang ended"]),
        (vec![call("/test.Echo/Hang", false), Pause, Reset, Pause], vec!["hang ended"]),
        (vec![call("/test.Echo/HangAfterHeaders", true), Pause, Reset, Pause], vec!["hang ended"]),
        // The handler would go on 50 ms after the read
        (vec![call("/test.Echo/BidiIgnoreErr", false), send(over, false), Pause], vec![]),
    ];
    for (steps, events) in calls {
        simulate(0, |runtime| async move {
            let service = Echo::new(&runtime);
            play(&runtime, &service, steps).await;
            assert_eq!(service.events(), events);
        });
    }
}

/// The handler sees the head of the request as grpc-go's does: the path with
/// its query, the authority from `:authority`, else from `host`, the
/// metadata, and the deadline.
#[test]
fn test_call_head() {
    simulate(0, |runtime| async move {
        let service = Echo::new(&runtime);
        let connection = connect(&runtime, &service, pending()).await;
        let fields = [("x-test", "v"), ("grpc-timeout", "10S")];
        // A request of HTTP/1.1's, forwarded: with a host, and no authority
        let mut forwarded = grpc_request("/test.Echo/Head", &[("host", "h:1")]);
        *forwarded.uri_mut() = Uri::from_static("/test.Echo/Head");
        let mut not_utf8 = grpc_request("/test.Echo/Head", &[]);
        *not_utf8.uri_mut() = Uri::from_static("/test.Echo/Head");
        let host = HeaderValue::from_bytes(b"h\xff:1").unwrap();
        not_utf8.headers_mut().insert(HOST, host);
        for request in [
            grpc_request("/test.Echo/Head?x=1", &fields),
            forwarded,
            not_utf8,
        ] {
            let (response, _send) = start(&connection.requests, request, true).await;
            assert_eq!(answer(response).await, (vec![], OK.to_owned()));
        }
        assert_eq!(
            service.events(),
            [
                r#"/test.Echo/Head?x=1 Some("a:1") Some("v") Some(10s)"#,
                r#"/test.Echo/Head Some("h:1") None None"#,
                "/test.Echo/Head None None None",
            ]
        );
    });
}

/// The headers that a handler takes are the request's, which the call keeps
/// none of.
#[test]
fn test_call_take_metadata_leaves_none() {
    simulate(0, |runtime| async move {
        let service = Echo::new(&runtime);
        let connection = connect(&runtime, &service, pending()).await;
        let request = grpc_request("/test.Echo/TakeMetadata", &[("x-test", "v")]);
        let (response, _send) = start(&connection.requests, request, true).await;
        assert_eq!(answer(response).await, (vec![], OK.to_owned()));
        assert_eq!(service.events(), [r#"taken Some("v"), 0 left"#]);
    });
}

/// A handler that doesn't read holds its client back after a window, h2's
/// default of 65,535 bytes: the window of a message goes back when the
/// handler takes it, and not before.
#[test]
fn test_requests_next_holds_the_window_of_unread_messages() {
    simulate(0, |runtime| async move {
        let service = Echo::new(&runtime);
        let connection = connect(&runtime, &service, pending()).await;
        let request = grpc_request("/test.Echo/Hold", &[]);
        let (response, mut send) = start(&connection.requests, request, false).await;
        // The handler waits for the first message, takes it, and then takes
        // the next after 10 s
        runtime.sleep(PAUSE).await;
        send.send_data(Bytes::from(msg("")), false).unwrap();
        // A message of 40,000 bytes, then 12,000 empty ones, held back after
        // the window, which the first message, taken, has left whole
        let rest = [frame(0, 40_000, &[0; 40_000]), vec![0; 60_000]].concat();
        let sent = send_until_held(&runtime, &mut send, &rest).await;
        assert_eq!(sent, 65_535);
        poll_fn(|cx| send.poll_capacity(cx)).await.unwrap().unwrap();
        let taken = Instant::default() + PAUSE + Duration::from_secs(10);
        assert_eq!(runtime.now(), taken);
        send.send_data(Bytes::copy_from_slice(&rest[sent..]), true)
            .unwrap();
        // The handler takes the rest 10 s later
        let count = Bytes::from("12000");
        assert_eq!(answer(response).await, (vec![count], OK.to_owned()));
        assert_eq!(runtime.now(), taken + Duration::from_secs(10));
    });
}

/// The window of the message that the handler waits for goes back as the
/// message arrives, whether the handler waits for it from the start or only
/// once a window of it has arrived, so a message longer than the window
/// arrives whole.
#[test]
fn test_requests_next_takes_a_message_longer_than_the_window() {
    let message: Bytes = (0..200_000_u32).map(|i| i as u8).collect();
    for seed in SEEDS {
        for (path, answered) in [
            ("/test.Echo/Unary", message.clone()),
            // After 10 s
            ("/test.Echo/Late", Bytes::from("1")),
        ] {
            let message = message.clone();
            simulate(seed, |runtime| async move {
                let service = Echo::new(&runtime);
                let connection = connect(&runtime, &service, pending()).await;
                let request = grpc_request(path, &[]);
                let (response, mut send) = start(&connection.requests, request, false).await;
                let data = frame(0, 200_000, &message);
                send.send_data(Bytes::from(data), true).unwrap();
                assert_eq!(answer(response).await, (vec![answered], OK.to_owned()));
            });
        }
    }
}

/// The window of what a call didn't read goes back to the connection when
/// the call ends, so the next calls of the connection aren't held back.
#[test]
fn test_serve_connection_returns_the_window_of_an_ended_call() {
    for seed in SEEDS {
        simulate(seed, |runtime| async move {
            let service = Echo::new(&runtime);
            let connection = connect(&runtime, &service, pending()).await;
            // Together more than the window of the connection
            for _ in 0..3 {
                let request = grpc_request("/test.Echo/First", &[]);
                let (response, mut send) = start(&connection.requests, request, false).await;
                send.send_data(Bytes::from(vec![0; 60_000]), true).unwrap();
                assert_eq!(answer(response).await, (vec![], OK.to_owned()));
            }
            let request = grpc_request("/test.Echo/Unary", &[]);
            let (response, mut send) = start(&connection.requests, request, false).await;
            send.send_data(Bytes::from(frame(0, 70_000, &[1; 70_000])), true)
                .unwrap();
            let message = Bytes::from(vec![1; 70_000]);
            assert_eq!(answer(response).await, (vec![message], OK.to_owned()));
        });
    }
}

/// A message waits for room in h2, and goes once the client reads.
#[test]
fn test_responses_send_waits_for_room() {
    for seed in SEEDS {
        simulate(seed, |runtime| async move {
            let service = Echo::new(&runtime);
            let connection = connect(&runtime, &service, pending()).await;
            let request = grpc_request("/test.Echo/Large", &[]);
            let (response, _send) = start(&connection.requests, request, true).await;
            let messages = vec![Bytes::from(vec![7; 100_000]); 3];
            assert_eq!(answer(response).await, (messages, OK.to_owned()));
            assert_eq!(
                service.events(),
                [
                    "large sent 1",
                    "large sent 2",
                    "large sent 3",
                    "large ended"
                ]
            );
        });
    }
}

/// A call whose client resets it while a message waits for room ends.
#[test]
fn test_serve_connection_ends_a_call_reset_while_send_waits() {
    simulate(0, |runtime| async move {
        let service = Echo::new(&runtime);
        let connection = connect(&runtime, &service, pending()).await;
        let request = grpc_request("/test.Echo/Large", &[]);
        let (_response, mut send) = start(&connection.requests, request, true).await;
        // The client reads nothing: the second message waits
        runtime.sleep(PAUSE).await;
        assert_eq!(service.events(), ["large sent 1"]);
        send.send_reset(Reason::CANCEL);
        runtime.sleep(PAUSE).await;
        assert_eq!(service.events(), ["large sent 1", "large ended"]);
    });
}

/// When the shutdown completes, the server takes no more calls, and returns
/// once the calls open then end.
#[test]
fn test_serve_connection_drains_the_calls_on_shutdown() {
    for seed in SEEDS {
        simulate(seed, |runtime| async move {
            let service = Echo::new(&runtime);
            let shutdown = runtime.sleep(Duration::from_secs(1));
            let connection = connect(&runtime, &service, shutdown).await;
            // The handler answers after 10 s
            let request = grpc_request("/test.Echo/Late", &[]);
            let (response, _send) = start(&connection.requests, request, true).await;
            runtime.sleep(Duration::from_secs(2)).await;
            let refused = async {
                let request = grpc_request("/test.Echo/Head", &[]);
                connection
                    .requests
                    .clone()
                    .ready()
                    .await?
                    .send_request(request, true)
            };
            assert!(refused.await.is_err());
            let count = Bytes::from("0");
            assert_eq!(answer(response).await, (vec![count], OK.to_owned()));
            connection.server.await.unwrap();
            assert_eq!(runtime.now(), Instant::default() + Duration::from_secs(10));
            assert!(service.events().is_empty());
        });
    }
}

/// A shutdown that completes before the client's preface ends the server.
#[test]
fn test_serve_connection_shuts_down_during_the_handshake() {
    simulate(0, |runtime| async move {
        let (_client, server_io) = duplex(1 << 16);
        let shutdown = runtime.sleep(Duration::from_secs(1));
        let service = Echo::new(&runtime);
        serve_connection(runtime.clone(), server_io, service, shutdown)
            .await
            .unwrap();
        assert_eq!(runtime.now(), Instant::default() + Duration::from_secs(1));
    });
}

/// A client that hasn't sent HTTP/2's preface within 120 s fails the
/// connection, as in grpc-go.
#[test]
fn test_serve_connection_fails_without_a_preface_in_time() {
    simulate(0, |runtime| async move {
        let (_client, server_io) = duplex(1 << 16);
        let service = Echo::new(&runtime);
        let served = serve_connection(runtime.clone(), server_io, service, pending()).await;
        assert_eq!(runtime.now(), Instant::default() + Duration::from_secs(120));
        let Err(error) = served else {
            panic!("the connection didn't fail");
        };
        assert!(matches!(error, ConnectionError::HandshakeTimeout));
        assert_eq!(error.to_string(), "no HTTP/2 preface within 120s");
        assert!(error.source().is_none());
    });
}

/// A client whose preface comes before the 120 s are over is served past
/// them.
#[test]
fn test_serve_connection_serves_a_preface_in_time() {
    simulate(0, |runtime| async move {
        let (client_io, server_io) = duplex(1 << 16);
        let service = Echo::new(&runtime);
        let served = serve_connection(runtime.clone(), server_io, service, pending());
        let _server = runtime.spawn(served);
        runtime.sleep(Duration::from_secs(119)).await;
        let (requests, connection) = h2::client::handshake(client_io).await.unwrap();
        let _client = runtime.spawn(async move {
            let _ = connection.await;
        });
        runtime.sleep(Duration::from_secs(10)).await;
        let request = grpc_request("/test.Echo/Unary", &[]);
        let (response, mut send) = start(&requests, request, false).await;
        send.send_data(Bytes::from(msg("hi")), true).unwrap();
        let (messages, status) = answer(response).await;
        assert_eq!((messages.len(), status.as_str()), (1, OK));
    });
}

/// The server fails with h2's error on a connection that doesn't start with
/// HTTP/2's preface.
#[test]
fn test_serve_connection_fails_on_a_bad_preface() {
    simulate(0, |runtime| async move {
        let (mut client, server_io) = duplex(1 << 16);
        let served = serve_connection(runtime.clone(), server_io, Echo::new(&runtime), pending());
        let server = runtime.spawn(served);
        client
            .write_all(b"GET / HTTP/1.1\r\nhost: a:1\r\n\r\n")
            .await
            .unwrap();
        let error = server.await.unwrap_err();
        let ConnectionError::Http2(h2_error) = &error else {
            panic!("the connection didn't fail with h2's error");
        };
        assert_eq!(h2_error.reason(), Some(Reason::PROTOCOL_ERROR));
        assert_eq!(error.to_string(), h2_error.to_string());
        assert!(error.source().is_some());
    });
}

/// The server fails with h2's error on an error of the connection's.
#[test]
fn test_serve_connection_fails_on_a_protocol_error() {
    simulate(0, |runtime| async move {
        let (mut client, server_io) = duplex(1 << 16);
        let served = serve_connection(runtime.clone(), server_io, Echo::new(&runtime), pending());
        let server = runtime.spawn(served);
        // DATA on the stream of the connection
        let bytes = [preface(), raw_frame(0, 0, 0, &[])].concat();
        client.write_all(&bytes).await.unwrap();
        let Err(ConnectionError::Http2(error)) = server.await else {
            panic!("the connection didn't fail with h2's error");
        };
        assert_eq!(error.reason(), Some(Reason::PROTOCOL_ERROR));
    });
}

/// A client may reset a call right after its HEADERS, before the server
/// takes it: the server answers nothing, whether it refuses the call or not.
#[test]
fn test_serve_connection_takes_a_call_reset_at_once() {
    simulate(0, |runtime| async move {
        let service = Echo::new(&runtime);
        let (mut client, server_io) = duplex(1 << 16);
        let served = serve_connection(runtime.clone(), server_io, service.clone(), pending());
        let server = runtime.spawn(served);
        let reset_call = |stream, content_type| {
            let fields = [
                (":method", "POST"),
                (":scheme", "http"),
                (":path", "/test.Echo/Hang"),
                (":authority", "a:1"),
                ("content-type", content_type),
            ];
            let headers = raw_frame(1, END_HEADERS, stream, &raw_headers(&fields));
            [headers, raw_frame(3, 0, stream, &CANCEL.to_be_bytes())].concat()
        };
        let bytes = [
            preface(),
            reset_call(1, "text/plain"),
            reset_call(3, "application/grpc"),
        ];
        client.write_all(&bytes.concat()).await.unwrap();
        runtime.sleep(PAUSE).await;
        drop(client);
        server.await.unwrap();
        assert!(service.events().is_empty());
    });
}

/// When the client goes away, the server returns and its calls end.
#[test]
fn test_serve_connection_ends_the_calls_when_the_client_goes_away() {
    simulate(0, |runtime| async move {
        let service = Echo::new(&runtime);
        let connection = connect(&runtime, &service, pending()).await;
        let request = grpc_request("/test.Echo/Hang", &[]);
        let _call = start(&connection.requests, request, false).await;
        runtime.sleep(PAUSE).await;
        drop(connection.client);
        connection.server.await.unwrap();
        runtime.sleep(PAUSE).await;
        assert_eq!(service.events(), ["hang ended"]);
    });
}

/// A message after its prefix, in a buffer that writes both, vectored or not.
#[test]
fn test_chunk() {
    let mut chunk = Chunk {
        prefix: [0, 0, 0, 0, 3],
        sent: 0,
        message: Bytes::from_static(b"abc"),
    };
    assert_eq!(chunk.remaining(), 8);
    assert_eq!(chunk.chunk(), [0, 0, 0, 0, 3]);
    assert_eq!(vectored(&chunk, 3), [&[0, 0, 0, 0, 3][..], b"abc"]);
    chunk.advance(3);
    assert_eq!(chunk.chunk(), [0, 3]);
    assert_eq!(vectored(&chunk, 1), [[0, 3]]);
    chunk.advance(3);
    assert_eq!(chunk.remaining(), 2);
    assert_eq!(chunk.chunk(), b"bc");
    assert_eq!(vectored(&chunk, 3), [b"bc"]);
    chunk.advance(2);
    assert_eq!(chunk.remaining(), 0);
    assert_eq!(chunk.chunk(), b"");
    assert!(vectored(&chunk, 3).is_empty());

    let empty = Chunk {
        prefix: [0; PREFIX_LEN],
        sent: 0,
        message: Bytes::new(),
    };
    assert_eq!(vectored(&empty, 3), [[0; PREFIX_LEN]]);
}

/// The slices that `chunk` fills of `n` slices.
fn vectored(chunk: &Chunk, n: usize) -> Vec<Vec<u8>> {
    let mut slices = vec![IoSlice::new(&[]); n];
    let filled = chunk.chunks_vectored(&mut slices);
    slices[..filled]
        .iter()
        .map(|slice| slice.to_vec())
        .collect()
}

/// The oracle's service, test.Echo, on raw messages, with methods of its own
/// for the tests that the oracle didn't script.
pub(super) struct Echo {
    runtime: Runtime,
    /// What the handlers saw or did, for the tests to check.
    events: RefCell<Vec<String>>,
    /// Whether the calls of `/test.Echo/Gated` may answer.
    open: Cell<bool>,
    /// The task of the call of `/test.Echo/Gated` that waits.
    gated: RefCell<Option<Waker>>,
}

impl Echo {
    pub(super) fn new(runtime: &Runtime) -> Rc<Echo> {
        Rc::new(Echo {
            runtime: runtime.clone(),
            events: RefCell::default(),
            open: Cell::new(false),
            gated: RefCell::default(),
        })
    }

    pub(super) fn events(&self) -> Vec<String> {
        self.events.borrow().clone()
    }

    /// Lets the calls of `/test.Echo/Gated` answer.
    pub(super) fn open(&self) {
        self.open.set(true);
        if let Some(gated) = self.gated.take() {
            gated.wake();
        }
    }

    async fn serve(&self, mut call: Call<'_>) -> Result<(), Status> {
        let method = call.method().to_owned();
        match method.as_str() {
            "/test.Echo/Unary" => {
                let message = call.requests.single().await?;
                call.responses.send(message).await
            }
            "/test.Echo/ServerStream" => {
                let message = call.requests.single().await?;
                call.responses.send(message.clone()).await?;
                call.responses.send(message).await
            }
            "/test.Echo/Empty" => call.requests.single().await.map(drop),
            "/test.Echo/UnaryIgnoreErr" => {
                let _ = call.requests.single().await;
                Ok(())
            }
            "/test.Echo/Fail" => {
                let message = call.requests.single().await?;
                call.responses.send(message).await?;
                Err(Status::new(Code::Aborted, "late"))
            }
            "/test.Echo/NotInitialized" => Err(constant::ProtocolError::NotInitialized.into()),
            "/test.Echo/NotInitializedLate" => {
                let message = call.requests.single().await?;
                call.responses.send(message).await?;
                Err(constant::ProtocolError::NotInitialized.into())
            }
            "/test.Echo/Bidi" => {
                while let Some(message) = call.requests.next().await? {
                    call.responses.send(message).await?;
                }
                Ok(())
            }
            "/test.Echo/BidiIgnoreErr" => loop {
                match call.requests.next().await {
                    Ok(Some(message)) => call.responses.send(message).await?,
                    Ok(None) => return Ok(()),
                    Err(_) => {
                        self.runtime.sleep(Duration::from_millis(50)).await;
                        self.events.borrow_mut().push("went on".to_owned());
                        return Err(Status::new(Code::Aborted, "handler's own"));
                    }
                }
            },
            "/test.Echo/Hang" => {
                let _ends = Ends(&self.events, "hang ended");
                pending().await
            }
            "/test.Echo/HangAfterHeaders" => {
                let _ends = Ends(&self.events, "hang ended");
                call.responses.send(Bytes::new()).await?;
                pending().await
            }
            "/test.Echo/TakeMetadata" => {
                let metadata = call.take_metadata();
                let x_test = metadata.get("x-test");
                let left = call.metadata().len();
                let seen = format!("taken {x_test:?}, {left} left");
                self.events.borrow_mut().push(seen);
                Ok(())
            }
            method if method.starts_with("/test.Echo/Head") => {
                let deadline = call
                    .deadline()
                    .map(|deadline| deadline - self.runtime.now());
                let x_test = call.metadata().get("x-test");
                let seen = format!("{method} {:?} {x_test:?} {deadline:?}", call.authority());
                self.events.borrow_mut().push(seen);
                Ok(())
            }
            "/test.Echo/Late" => {
                self.runtime.sleep(Duration::from_secs(10)).await;
                let mut count = 0;
                while call.requests.next().await?.is_some() {
                    count += 1;
                }
                call.responses.send(Bytes::from(count.to_string())).await
            }
            "/test.Echo/First" => call.requests.next().await.map(drop),
            "/test.Echo/Hold" => {
                call.requests.next().await?;
                self.runtime.sleep(Duration::from_secs(10)).await;
                call.requests.next().await?;
                self.runtime.sleep(Duration::from_secs(10)).await;
                let mut count = 0;
                while call.requests.next().await?.is_some() {
                    count += 1;
                }
                call.responses.send(Bytes::from(count.to_string())).await
            }
            "/test.Echo/FailTwice" => {
                let _ = call.requests.next().await;
                let huge = Bytes::from(vec![0; MAX_SEND_MESSAGE_LEN + 1]);
                let _ = call.responses.send(huge).await;
                Ok(())
            }
            "/test.Echo/Large" => {
                let _ends = Ends(&self.events, "large ended");
                for i in 1..=3 {
                    call.responses.send(Bytes::from(vec![7; 100_000])).await?;
                    self.events.borrow_mut().push(format!("large sent {i}"));
                }
                Ok(())
            }
            "/test.Echo/Percent" => Err(Status::new(Code::Aborted, "100% \u{2713}")),
            "/test.Echo/Huge" => {
                // Zeros, which the system maps as they are written: never
                let huge = Bytes::from(vec![0; MAX_SEND_MESSAGE_LEN + 1]);
                let _ = call.responses.send(huge).await;
                Ok(())
            }
            "/test.Echo/Gated" => {
                self.events.borrow_mut().push("gated".to_owned());
                poll_fn(|cx| {
                    if self.open.get() {
                        return Poll::Ready(());
                    }
                    *self.gated.borrow_mut() = Some(cx.waker().clone());
                    Poll::Pending
                })
                .await;
                call.responses.send(Bytes::from("opened")).await
            }
            "/test.Echo/Woken" => {
                while let Some(message) = when_woken(call.requests.next()).await? {
                    when_woken(call.responses.send(message)).await?;
                }
                Ok(())
            }
            _ => Err(Status::new(
                Code::Unimplemented,
                format!("unknown method {method}"),
            )),
        }
    }
}

impl Service for Echo {
    async fn call<'a>(&'a self, call: Call<'a>) -> Status {
        match self.serve(call).await {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(status) => status,
        }
    }
}

/// Records an event when dropped: when its handler ends, or its call drops
/// it.
struct Ends<'a>(&'a RefCell<Vec<String>>, &'static str);

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        self.0.borrow_mut().push(self.1.to_owned());
    }
}

/// Runs `future`, polling it only when its own waker wakes, as
/// `FuturesUnordered` polls its futures: the handles must wake the waker
/// that polled them, which isn't the call task's.
async fn when_woken<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let own = Arc::new(OwnWaker {
        woken: AtomicBool::new(true),
        task: Mutex::new(Waker::noop().clone()),
    });
    let waker = Waker::from(own.clone());
    poll_fn(|cx| {
        own.task.lock().unwrap().clone_from(cx.waker());
        if !own.woken.swap(false, Ordering::Relaxed) {
            return Poll::Pending;
        }
        future.as_mut().poll(&mut Context::from_waker(&waker))
    })
    .await
}

/// The waker of a future of `when_woken`, which wakes the task that polls it.
struct OwnWaker {
    woken: AtomicBool,
    task: Mutex<Waker>,
}

impl Wake for OwnWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Relaxed);
        self.task.lock().unwrap().wake_by_ref();
    }
}

/// A step of a call of a client's, as the Go oracle scripts them.
enum Step {
    /// Opens the call with a request, which this ends too if `true`.
    Headers(Box<Request<()>>, bool),
    /// Sends bytes of the request, the last if `true`.
    Data(Vec<u8>, bool),
    /// Waits for 200 ms, and logs `|`.
    Pause,
    /// Resets the call with `CANCEL`.
    Reset,
}

use Step::{Pause, Reset};

fn headers(request: Request<()>, end: bool) -> Step {
    Step::Headers(Box::new(request), end)
}

fn call(path: &str, end: bool) -> Step {
    headers(grpc_request(path, &[]), end)
}

/// A call with a deadline of 100 ms.
fn timed(path: &str, end: bool) -> Step {
    headers(grpc_request(path, &[("grpc-timeout", "100m")]), end)
}

fn send(bytes: Vec<u8>, end: bool) -> Step {
    Step::Data(bytes, end)
}

/// Plays the steps of a call on a connection of its own to `service`, and
/// returns what the server sent, as the Go oracle logs it.
async fn play(runtime: &Runtime, service: &Rc<Echo>, steps: Vec<Step>) -> String {
    let connection = connect(runtime, service, pending()).await;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut stream = None;
    for step in steps {
        match step {
            Step::Headers(request, end) => {
                let (response, send) = start(&connection.requests, *request, end).await;
                let send = Rc::new(RefCell::new(send));
                runtime
                    .spawn(read(response, send.clone(), log.clone()))
                    .detach();
                stream = Some(send);
            }
            Step::Data(bytes, end) => {
                let mut send = stream.as_ref().unwrap().borrow_mut();
                send.send_data(Bytes::from(bytes), end).unwrap();
            }
            Pause => {
                runtime.sleep(PAUSE).await;
                log.borrow_mut().push("|".to_owned());
            }
            Reset => {
                stream
                    .as_ref()
                    .unwrap()
                    .borrow_mut()
                    .send_reset(Reason::CANCEL);
                log.borrow_mut()
                    .push("(client RST_STREAM[CANCEL])".to_owned());
            }
        }
    }
    log.borrow().join(" ")
}

/// Logs what the server sends of the answer to a call, as the oracle does,
/// but from what h2's client makes of it: the head of the response with
/// `END_STREAM` when it ends the stream, its DATA frames, its trailers, and
/// the server's reset.
async fn read(
    response: ResponseFuture,
    send: Rc<RefCell<SendStream<Bytes>>>,
    log: Rc<RefCell<Vec<String>>>,
) {
    let push = |event: String| log.borrow_mut().push(event);
    let response = match response.await {
        Ok(response) => response,
        Err(error) => return push_reset(&log, &error),
    };
    let (head, mut body) = response.into_parts();
    let mut fields = vec![format!(":status=\"{}\"", head.status.as_str())];
    fields.extend(fields_of(&head.headers));
    if body.is_end_stream() {
        fields.push("END_STREAM".to_owned());
    }
    push(format!("HEADERS[{}]", fields.join(" ")));
    while let Some(data) = body.data().await {
        match data {
            Ok(data) => {
                body.flow_control().release_capacity(data.len()).unwrap();
                let hex: String = data.iter().map(|byte| format!("{byte:02x}")).collect();
                push(format!("DATA[{hex}]"));
            }
            Err(error) => return push_reset(&log, &error),
        }
    }
    match body.trailers().await {
        Ok(Some(trailers)) => push(format!(
            "HEADERS[{} END_STREAM]",
            fields_of(&trailers).join(" ")
        )),
        Ok(None) => {}
        Err(error) => return push_reset(&log, &error),
    }
    let reset = poll_fn(|cx| send.borrow_mut().poll_reset(cx)).await;
    push(format!("RST_STREAM[{:?}]", reset.unwrap()));
}

fn fields_of(headers: &HeaderMap) -> Vec<String> {
    headers
        .iter()
        .map(|(name, value)| format!("{name}={value:?}"))
        .collect()
}

/// Logs the reset that ended a call, unless the client reset it.
fn push_reset(log: &RefCell<Vec<String>>, error: &h2::Error) {
    if error.is_remote() {
        let reason = error.reason().unwrap();
        log.borrow_mut().push(format!("RST_STREAM[{reason:?}]"));
    }
}

/// The messages of the answer to a call, and its status, as a client of
/// gRPC's reads them.
pub(super) async fn answer(response: ResponseFuture) -> (Vec<Bytes>, String) {
    let (head, mut body) = response.await.unwrap().into_parts();
    let mut deframer = MessageDeframer::new(usize::MAX);
    let mut messages = Vec::new();
    loop {
        match body.data().await {
            Some(Ok(data)) => {
                body.flow_control().release_capacity(data.len()).unwrap();
                deframer.push(data);
                while let Some(message) = deframer.take_message().unwrap() {
                    messages.push(message);
                }
            }
            // The server's reset after the end of the answer to a request
            // that hadn't ended
            Some(Err(error)) if error.reason() == Some(Reason::NO_ERROR) => break,
            Some(Err(error)) => panic!("{error}"),
            None => break,
        }
    }
    let trailers = match body.trailers().await {
        Ok(trailers) => trailers,
        Err(error) if error.reason() == Some(Reason::NO_ERROR) => None,
        Err(error) => panic!("{error}"),
    };
    let status = trailers.as_ref().unwrap_or(&head.headers);
    let (code, message) = (&status[GRPC_STATUS], &status[GRPC_MESSAGE]);
    (
        messages,
        format!("grpc-status={code:?} grpc-message={message:?}"),
    )
}

/// A connection of h2's client to a server of `service`.
struct Connection {
    requests: SendRequest<Bytes>,
    /// The task of the server.
    server: JoinHandle<Result<(), ConnectionError>>,
    /// The task of the client's side: dropping it closes the client's end.
    client: JoinHandle<()>,
}

/// Connects h2's client to a server of `service`, which serves it until
/// `shutdown` completes.
async fn connect(
    runtime: &Runtime,
    service: &Rc<Echo>,
    shutdown: impl Future<Output = ()> + 'static,
) -> Connection {
    let (client_io, server_io) = duplex(1 << 20);
    let served = serve_connection(runtime.clone(), server_io, service.clone(), shutdown);
    let server = runtime.spawn(served);
    let (requests, connection) = h2::client::handshake(client_io).await.unwrap();
    let client = runtime.spawn(async move {
        let _ = connection.await;
    });
    Connection {
        requests,
        server,
        client,
    }
}

/// Sends `data` as the window lets it go, and returns how much of it went
/// before the window held the rest back for a second.
async fn send_until_held(runtime: &Runtime, send: &mut SendStream<Bytes>, data: &[u8]) -> usize {
    let mut sent = 0;
    while sent < data.len() {
        send.reserve_capacity(data.len() - sent);
        let capacity = poll_fn(|cx| send.poll_capacity(cx));
        let Ok(capacity) = runtime.timeout(Duration::from_secs(1), capacity).await else {
            break;
        };
        let capacity = capacity.unwrap().unwrap();
        let chunk = Bytes::copy_from_slice(&data[sent..sent + capacity]);
        send.send_data(chunk, false).unwrap();
        sent += capacity;
    }
    sent
}

/// Starts a call with `request`, which ends the request too if `end`.
async fn start(
    requests: &SendRequest<Bytes>,
    request: Request<()>,
    end: bool,
) -> (ResponseFuture, SendStream<Bytes>) {
    let mut requests = requests.clone().ready().await.unwrap();
    requests.send_request(request, end).unwrap()
}

/// The request of a client of gRPC's that calls `path`, with `fields` set.
pub(super) fn grpc_request(path: &str, fields: &[(&'static str, &'static str)]) -> Request<()> {
    let mut request = Request::builder()
        .method(Method::POST)
        .uri(format!("http://a:1{path}"))
        .header(CONTENT_TYPE, "application/grpc")
        .header("te", "trailers")
        .body(())
        .unwrap();
    for &(name, value) in fields {
        request
            .headers_mut()
            .insert(name, HeaderValue::from_static(value));
    }
    request
}

/// A message of gRPC's, with a prefix of `format` and `len`.
pub(super) fn frame(format: u8, len: u32, payload: &[u8]) -> Vec<u8> {
    let [a, b, c, d] = len.to_be_bytes();
    [&[format, a, b, c, d], payload].concat()
}

/// A message of a `BytesValue` of `value`, as the oracle sends.
fn msg(value: &str) -> Vec<u8> {
    let payload = match value.len() {
        0 => vec![],
        len => [&[0x0a, u8::try_from(len).unwrap()], value.as_bytes()].concat(),
    };
    frame(0, u32::try_from(payload.len()).unwrap(), &payload)
}

const END_HEADERS: u8 = 0x4;
const CANCEL: u32 = 0x8;

/// The client's preface, and its SETTINGS: the start of a connection.
fn preface() -> Vec<u8> {
    [
        b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec(),
        raw_frame(4, 0, 0, &[]),
    ]
    .concat()
}

/// A frame of HTTP/2's.
fn raw_frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let len = u32::try_from(payload.len()).unwrap().to_be_bytes();
    [&len[1..], &[kind, flags], &stream.to_be_bytes(), payload].concat()
}

/// A block of HPACK's of `fields`, as literals that the decoder doesn't
/// index, of under 127 bytes each.
fn raw_headers(fields: &[(&str, &str)]) -> Vec<u8> {
    let mut block = Vec::new();
    for (name, value) in fields {
        block.push(0);
        for part in [name, value] {
            block.push(u8::try_from(part.len()).unwrap());
            block.extend_from_slice(part.as_bytes());
        }
    }
    block
}

/// Runs `test` in a simulation of `seed`.
fn simulate<F: Future>(seed: u64, test: impl FnOnce(Runtime) -> F) -> F::Output {
    let simulation = Simulation::new(seed);
    simulation.block_on(test(simulation.runtime()))
}

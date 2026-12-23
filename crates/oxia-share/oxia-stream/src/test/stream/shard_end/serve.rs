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
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use bytes::Bytes;
use oxia_error::{Code, ProtocolError, Status};
use oxia_rpc::grpc::MAX_SEND_MESSAGE_LEN;
use oxia_rt::Runtime;

use oxia_rpc::grpc_server::{Call, GrpcServer, Service};
use oxia_rpc::test_client::{Client, answer, client_of, expected, start, start_open};

use crate::method::{Port, find};
use crate::stream::{Cancelled, Open, ShardEnd, ToShard, serve};

/// A call to a shard reaches it with its head, and the shard's answer comes
/// back.
#[test]
fn test_serve_passes_a_call_to_its_shard() {
    run(|runtime| async move {
        let log = Log::default();
        let client = serving(&runtime, echoing(&log)).await;
        let fields = [("x-test", "v"), ("grpc-timeout", "5S")];
        let (response, _send) = start(&client, WRITE, &fields, &[b"\x08\x03"]).await;
        let answer = answer(response).await;
        assert_eq!(answer, expected(&[b"\x08\x03"], &Status::new(Code::Ok, "")));
        assert_eq!(
            log.take(),
            [
                r#"open Write, deadline true, x-test Some("v")"#,
                r#"message b"\x08\x03""#,
                "half-close",
            ]
        );
    });
}

/// The status that a shard ends a call with reaches the client, with its
/// details, after the response messages.
#[test]
fn test_serve_relays_the_responses_and_the_status() {
    run(|runtime| async move {
        let status = Status::from(ProtocolError::SessionNotFound);
        let client = serving(&runtime, {
            let status = status.clone();
            move |runtime: &Runtime, end| {
                runtime.spawn(answer_three(end, status.clone())).detach();
            }
        })
        .await;
        let (response, _send) = start(&client, READ, &[], &[b"\x08\x00"]).await;
        let messages: [&[u8]; 3] = [b"1", b"2", b"3"];
        assert_eq!(answer(response).await, expected(&messages, &status));
    });
}

/// A stream of requests reaches its shard as the shard grants credit, and the
/// others wait in the transport.
#[test]
fn test_serve_passes_requests_as_the_shard_grants_credit() {
    run(|runtime| async move {
        let log = Log::default();
        let client = serving(&runtime, {
            let log = log.clone();
            move |runtime: &Runtime, end| {
                let slow = slow(runtime.clone(), log.clone(), end);
                runtime.spawn(slow).detach();
            }
        })
        .await;
        let fields = [("shard-id", "4"), ("namespace", "default")];
        let messages: [&[u8]; 4] = [b"a", b"b", b"c", b"d"];
        let (response, _send) = start(&client, WRITE_STREAM, &fields, &messages).await;
        runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(log.take(), [r#"message b"a""#, r#"message b"b""#]);
        assert_eq!(
            answer(response).await,
            expected(&[], &Status::new(Code::Ok, ""))
        );
        assert_eq!(
            log.take(),
            [
                "granted",
                r#"message b"c""#,
                r#"message b"d""#,
                "half-close"
            ]
        );
    });
}

/// A client that doesn't read the responses holds its shard back, once it has
/// sent those that fill the window of the client, 65,535 bytes, and as many
/// for the credit, at least: grpc-go's `Send` takes 8 of the 12, grpc-compio's
/// server buffers 2 more. The client gets them all once it reads.
#[test]
fn test_serve_holds_the_shard_back_for_a_slow_client() {
    run(|runtime| async move {
        let sent = Arc::new(AtomicU8::new(0));
        let client = serving(&runtime, {
            let sent = Arc::clone(&sent);
            move |runtime: &Runtime, end| {
                runtime.spawn(send_twelve(Arc::clone(&sent), end)).detach();
            }
        })
        .await;
        let (response, _send) = start(&client, READ, &[], &[b"\x08\x00"]).await;
        runtime.sleep(Duration::from_secs(1)).await;
        assert!(
            (4..12).contains(&sent.load(Ordering::Relaxed)),
            "{}",
            sent.load(Ordering::Relaxed)
        );
        let messages: Vec<_> = (0..12).map(sixteen_kib).collect();
        let messages: Vec<_> = messages.iter().map(|message| &message[..]).collect();
        let ok = Status::new(Code::Ok, "");
        assert_eq!(answer(response).await, expected(&messages, &ok));
    });
}

/// A client that resets its call cancels the stream of the shard.
#[test]
fn test_serve_cancels_the_stream_when_the_client_resets() {
    run(|runtime| async move {
        let log = Log::default();
        let client = serving(&runtime, hanging(&log)).await;
        let (_response, mut send) = start(&client, READ, &[], &[b"\x08\x00"]).await;
        runtime.sleep(Duration::from_secs(1)).await;
        send.cancel();
        runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(
            log.take(),
            [
                "open Read, deadline None",
                "message",
                "half-close",
                "cancel"
            ]
        );
    });
}

/// A call whose deadline passes cancels the stream of the shard, which knows
/// the deadline from the head of the call.
#[test]
fn test_serve_cancels_the_stream_when_the_deadline_passes() {
    run(|runtime| async move {
        let log = Log::default();
        let client = serving(&runtime, hanging(&log)).await;
        let fields = [("grpc-timeout", "1S")];
        let (response, _send) = start(&client, READ, &fields, &[b"\x08\x00"]).await;
        let (_, (code, _, _)) = answer(response).await;
        assert_eq!(code, (Code::DeadlineExceeded as i32).to_string());
        // The shard's stream is canceled once the call ended
        let mut events = log.take();
        for _ in 0..1000 {
            if events.last().is_some_and(|event| event == "cancel") {
                break;
            }
            runtime.sleep(Duration::from_millis(10)).await;
            events.extend(log.take());
        }
        assert_eq!(
            events,
            [
                "open Read, deadline Some(1s)",
                "message",
                "half-close",
                "cancel"
            ]
        );
    });
}

/// A request whose messages fail to read, as the client resets it before it
/// ends, ends the call with the transport's status, and cancels the stream of
/// the shard.
#[test]
fn test_serve_ends_a_call_whose_request_fails_to_read() {
    run(|runtime| async move {
        let log = Log::default();
        let client = serving(&runtime, hanging(&log)).await;
        let fields = [("shard-id", "4"), ("namespace", "default")];
        let (_response, mut send) = start_open(&client, WRITE_STREAM, &fields).await;
        runtime.sleep(Duration::from_secs(1)).await;
        send.cancel();
        runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(log.take(), ["open WriteStream, deadline None", "cancel"]);
    });
}

/// A response message that fails to send ends the call with the transport's
/// status, and cancels the stream of the shard.
#[test]
fn test_serve_ends_a_call_whose_response_fails_to_send() {
    run(|runtime| async move {
        let log = Log::default();
        let client = serving(&runtime, {
            let log = log.clone();
            move |runtime: &Runtime, end| {
                runtime.spawn(send_huge(log.clone(), end)).detach();
            }
        })
        .await;
        let (response, _send) = start(&client, READ, &[], &[b"\x08\x00"]).await;
        let message = "cannot send a message of 2147483643 bytes: at most 2147483642 fit";
        let status = Status::new(Code::ResourceExhausted, message);
        assert_eq!(answer(response).await, expected(&[], &status));
        runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(log.take(), ["cancelled"]);
    });
}

/// A shard that drops a call without a status ends it with `Internal`.
#[test]
fn test_serve_ends_a_call_that_its_shard_drops() {
    run(|runtime| async move {
        let client = serving(&runtime, |_, end| drop(end)).await;
        let (response, _send) = start(&client, READ, &[], &[b"\x08\x00"]).await;
        let status = Status::new(Code::Internal, "the shard ended the call without a status");
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";
const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";

/// What the hooks did, in order.
#[derive(Debug, Clone, Default)]
struct Log(Rc<RefCell<Vec<String>>>);

impl Log {
    fn push(&self, event: impl Into<String>) {
        self.0.borrow_mut().push(event.into());
    }

    fn take(&self) -> Vec<String> {
        self.0.take()
    }
}

/// Serves each call of the public port as one to the shard 0, with a hook.
struct Hooked<H> {
    runtime: Runtime,
    hook: H,
}

impl<H: Fn(&Runtime, ShardEnd) + 'static> Service for Hooked<H> {
    async fn call(&self, mut call: Call) -> Status {
        let method = find(Port::Public, call.method()).unwrap();
        let mut message = None;
        if !method.kind.client_streaming() {
            message = Some(call.requests.single().await.unwrap());
        }
        let head = Open {
            method,
            shard: 0,
            term: None,
            metadata: call.take_metadata(),
            deadline: call.deadline(),
        };
        serve(head, message, call.requests, call.responses, |end| {
            (self.hook)(&self.runtime, end);
        })
        .await
    }
}

/// A client of a server that serves its calls with `hook`, for as long as the
/// test runs.
async fn serving(runtime: &Runtime, hook: impl Fn(&Runtime, ShardEnd) + 'static) -> Client {
    let service = Rc::new(Hooked {
        runtime: runtime.clone(),
        hook,
    });
    let started = GrpcServer::start(runtime, "test", "127.0.0.1:0", service, None, None);
    let server = started.await.unwrap();
    let client = client_of(runtime, server.port());
    std::mem::forget(server);
    client
}

fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    Runtime::block_on_compio(test).expect("compio starts");
}

/// A hook that logs the head and the frames of each call, sends back each
/// request message, and ends the call with `OK` at the end of the request.
fn echoing(log: &Log) -> impl Fn(&Runtime, ShardEnd) + 'static {
    let log = log.clone();
    move |runtime, end| {
        let log = log.clone();
        let echo = async move {
            let head = end.head();
            let (name, deadline) = (head.method.name, head.deadline.is_some());
            let header = head.metadata.get("x-test");
            log.push(format!(
                "open {name}, deadline {deadline}, x-test {header:?}"
            ));
            loop {
                match end.next().await {
                    ToShard::Message(message) => {
                        log.push(format!("message {message:?}"));
                        end.send(message).await.unwrap();
                    }
                    ToShard::HalfClose => {
                        log.push("half-close");
                        return end.close(Status::new(Code::Ok, ""));
                    }
                    ToShard::Cancel => unreachable!("the client waits for the answer"),
                }
            }
        };
        runtime.spawn(echo).detach();
    }
}

/// A hook that serves each call with [`hang`].
fn hanging(log: &Log) -> impl Fn(&Runtime, ShardEnd) + 'static {
    let log = log.clone();
    move |runtime, end| {
        let hang = hang(runtime.clone(), log.clone(), end);
        runtime.spawn(hang).detach();
    }
}

/// Logs the frames of a call, with credit for its request messages, and never
/// answers it.
async fn hang(runtime: Runtime, log: Log, end: ShardEnd) {
    let head = end.head();
    // In whole seconds, rounded up: the client sends the time left when the
    // request goes out, as grpc-go does, a little less than the call's timeout
    let timeout = head.deadline.map(|deadline| {
        let left = deadline - runtime.now();
        Duration::from_secs(left.as_secs_f64().ceil() as u64)
    });
    log.push(format!("open {}, deadline {timeout:?}", head.method.name));
    end.grant(1);
    loop {
        match end.next().await {
            ToShard::Message(_) => log.push("message"),
            ToShard::HalfClose => break log.push("half-close"),
            ToShard::Cancel => return log.push("cancel"),
        }
    }
    assert_eq!(end.next().await, ToShard::Cancel);
    log.push("cancel");
}

/// Answers a call with three messages and `status`.
async fn answer_three(end: ShardEnd, status: Status) {
    assert!(matches!(end.next().await, ToShard::Message(_)));
    assert_eq!(end.next().await, ToShard::HalfClose);
    for message in ["1", "2", "3"] {
        end.send(Bytes::from_static(message.as_bytes()))
            .await
            .unwrap();
    }
    end.close(status);
}

/// Answers a call with the messages [`sixteen_kib`] of 0 to 11, counting in
/// `sent` those that it has sent.
async fn send_twelve(sent: Arc<AtomicU8>, end: ShardEnd) {
    for i in 0..12 {
        end.send(sixteen_kib(i)).await.unwrap();
        sent.store(i + 1, Ordering::Relaxed);
    }
    end.close(Status::new(Code::Ok, ""));
}

/// The response message `i` of several: 16 KiB with its prefix of 5 bytes.
fn sixteen_kib(i: u8) -> Bytes {
    Bytes::from(vec![i; 16 * 1024 - 5])
}

/// Sends a response message over the limit of the transport, and another,
/// which waits for credit: logs that the second is cancelled.
async fn send_huge(log: Log, end: ShardEnd) {
    // Zeros, which the system maps as they are written: never
    let huge = Bytes::from(vec![0; MAX_SEND_MESSAGE_LEN + 1]);
    assert_eq!(end.send(huge).await, Err(Cancelled));
    assert_eq!(end.send(Bytes::new()).await, Err(Cancelled));
    log.push("cancelled");
}

/// Grants credit for two request messages, then for the others after 10 s,
/// logging each, and ends the call at the end of the request.
async fn slow(runtime: Runtime, log: Log, end: ShardEnd) {
    end.grant(2);
    for _ in 0..2 {
        let ToShard::Message(message) = end.next().await else {
            unreachable!()
        };
        log.push(format!("message {message:?}"));
    }
    runtime.sleep(Duration::from_secs(10)).await;
    log.push("granted");
    end.grant(10);
    loop {
        match end.next().await {
            ToShard::Message(message) => log.push(format!("message {message:?}")),
            frame => {
                assert_eq!(frame, ToShard::HalfClose);
                log.push("half-close");
                return end.close(Status::new(Code::Ok, ""));
            }
        }
    }
}

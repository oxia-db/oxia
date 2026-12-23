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
//! The calls that a data server serves on the slot of their shard
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http::{HeaderMap, HeaderValue};
use oxia_error::{Code, Status};
use oxia_rt::Instant;

use crate::method::{Port, find};
use crate::stream::{
    CallerEnd, Cancelled, Open, RESPONSE_CREDIT, ShardEnd, ToCaller, ToShard, open,
};

/// Polls `future` once.
fn poll_now<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

fn message(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

/// A call to `Replicate`, or to `Read` with its `request`.
fn call(request: Option<Bytes>) -> (CallerEnd, ShardEnd) {
    let (port, path) = match request {
        Some(_) => (Port::Public, "/io.oxia.proto.v1.OxiaClient/Read"),
        None => (Port::Internal, "/replication.OxiaLogReplication/Replicate"),
    };
    let mut metadata = HeaderMap::new();
    metadata.insert("shard-id", HeaderValue::from_static("7"));
    let head = Open {
        method: find(port, path).unwrap(),
        shard: 7,
        term: Some(3),
        metadata,
        deadline: Some(Instant::default()),
    };
    open(head, request)
}

#[test]
fn test_shard_end_head() {
    let (_caller, end) = call(None);
    let head = end.head();
    assert_eq!(head.method.name, "Replicate");
    assert_eq!((head.shard, head.term), (7, Some(3)));
    assert_eq!(head.metadata["shard-id"], "7");
    assert_eq!(head.deadline, Some(Instant::default()));
    assert!(format!("{end:?}").contains("over: false"));
}

/// The request that came with the call takes no credit, and nothing but the
/// cancel follows its end.
#[test]
fn test_shard_end_next_reads_the_request_of_the_call() {
    let (caller, end) = call(Some(message("m")));
    assert_eq!(
        poll_now(end.next()),
        Poll::Ready(ToShard::Message(message("m")))
    );
    assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::HalfClose));
    end.grant(1);
    assert_eq!(poll_now(end.next()), Poll::Pending);
    drop(caller);
    assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::Cancel));
    assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::Cancel));
}

/// Each request message takes one of the credit, without which the shard
/// reads none.
#[test]
fn test_shard_end_next_reads_with_credit() {
    let (caller, end) = call(None);
    assert_eq!(poll_now(caller.credit()), Poll::Pending);
    end.grant(1);
    assert_eq!(poll_now(caller.credit()), Poll::Ready(()));
    caller.send(message("a"));
    caller.half_close();
    assert_eq!(
        poll_now(end.next()),
        Poll::Ready(ToShard::Message(message("a")))
    );
    assert_eq!(poll_now(end.next()), Poll::Pending);
    end.grant(1);
    assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::HalfClose));
    assert_eq!(poll_now(end.next()), Poll::Pending);
}

/// The cancel comes before what the call still holds, and fails the sends.
#[test]
fn test_shard_end_next_after_the_cancel() {
    let (caller, end) = call(Some(message("m")));
    drop(caller);
    assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::Cancel));
    assert_eq!(
        poll_now(end.send(message("a"))),
        Poll::Ready(Err(Cancelled))
    );
}

/// The shard sends while there is room, however little.
#[test]
fn test_shard_end_send_waits_for_room() {
    let (caller, end) = call(Some(message("m")));
    let large = Bytes::from(vec![0; RESPONSE_CREDIT as usize]);
    assert_eq!(poll_now(end.send(large.clone())), Poll::Ready(Ok(())));
    assert_eq!(poll_now(end.send(message("a"))), Poll::Pending);
    assert_eq!(
        poll_now(caller.next()),
        Poll::Ready(ToCaller::Message(large))
    );
    caller.grant(RESPONSE_CREDIT);
    assert_eq!(poll_now(end.send(message("a"))), Poll::Ready(Ok(())));
}

#[test]
fn test_shard_end_close_ends_the_call_after_the_messages() {
    let (caller, end) = call(Some(message("m")));
    assert_eq!(poll_now(caller.next()), Poll::Pending);
    assert_eq!(poll_now(end.send(message("a"))), Poll::Ready(Ok(())));
    let status = Status::new(Code::Aborted, "done");
    end.close(status.clone());
    assert_eq!(
        poll_now(caller.next()),
        Poll::Ready(ToCaller::Message(message("a")))
    );
    assert_eq!(
        poll_now(caller.next()),
        Poll::Ready(ToCaller::Close(status))
    );
}

/// A shard that drops a call without a status ends it with `Internal`.
#[test]
fn test_shard_end_drop_ends_the_call_with_internal() {
    let (caller, end) = call(Some(message("m")));
    drop(end);
    let status = Status::new(Code::Internal, "the shard ended the call without a status");
    assert_eq!(
        poll_now(caller.next()),
        Poll::Ready(ToCaller::Close(status))
    );
    assert!(format!("{caller:?}").starts_with("CallerEnd"));
}

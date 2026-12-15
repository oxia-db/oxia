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

use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;

use http::HeaderValue;
use oxia_alloc_counter::allocations;

use super::*;
use crate::router::method::{Port, find};

/// The request of a unary call goes to the shard with the call, and its end.
#[test]
fn test_open_passes_the_request_of_a_unary_call() {
    let (caller, end) = open(
        head("/replication.OxiaCoordination/NewTerm"),
        Some(message("m")),
    );
    assert_eq!(
        poll_now(end.next()),
        Poll::Ready(ToShard::Message(message("m")))
    );
    assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::HalfClose));
    assert_eq!(poll_now(end.next()), Poll::Pending);
    drop(caller);
    assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::Cancel));
}

/// The router passes a request message of a stream only with the shard's
/// credit, which wakes it, and which adds up.
#[test]
fn test_caller_end_credit_waits_for_the_shard() {
    let (caller, end) = open(head(REPLICATE), None);
    let (count, waker) = counting_waker();
    let mut credit = pin!(caller.credit());
    assert_eq!(poll(credit.as_mut(), &waker), Poll::Pending);
    end.grant(1);
    end.grant(1);
    assert_eq!(count.load(Ordering::Relaxed), 1);
    assert_eq!(poll(credit.as_mut(), &waker), Poll::Ready(()));
    caller.send(message("a"));
    assert_eq!(poll_now(caller.credit()), Poll::Ready(()));
    caller.send(message("b"));
    assert_eq!(poll_now(caller.credit()), Poll::Pending);
}

/// The shard reads the request messages in order, then the end of the
/// request, and each wakes it.
#[test]
fn test_caller_end_send_wakes_the_shard() {
    let (caller, end) = open(head(REPLICATE), None);
    let (count, waker) = counting_waker();
    let mut next = pin!(end.next());
    assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
    end.grant(2);
    caller.send(message("a"));
    assert_eq!(count.load(Ordering::Relaxed), 1);
    assert_eq!(
        poll(next.as_mut(), &waker),
        Poll::Ready(ToShard::Message(message("a")))
    );
    caller.send(message("b"));
    assert_eq!(
        poll_now(end.next()),
        Poll::Ready(ToShard::Message(message("b")))
    );
    let mut next = pin!(end.next());
    assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
    caller.half_close();
    assert_eq!(count.load(Ordering::Relaxed), 2);
    assert_eq!(poll(next.as_mut(), &waker), Poll::Ready(ToShard::HalfClose));
    // The end of the request is read once
    let mut next = pin!(end.next());
    assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
    drop(caller);
    assert_eq!(count.load(Ordering::Relaxed), 3);
    assert_eq!(poll(next.as_mut(), &waker), Poll::Ready(ToShard::Cancel));
}

/// A stream that the router drops is cancelled: the shard reads the cancel
/// before the messages left, and again after, and a send that waits for
/// credit fails.
#[test]
fn test_caller_end_drop_cancels_the_stream() {
    let (caller, end) = open(head(REPLICATE), None);
    end.grant(1);
    caller.send(message("unread"));
    let first = taking(RESPONSE_CREDIT);
    assert_eq!(poll_now(end.send(first)), Poll::Ready(Ok(())));
    let (count, waker) = counting_waker();
    let mut send = pin!(end.send(message("r2")));
    assert_eq!(poll(send.as_mut(), &waker), Poll::Pending);
    drop(caller);
    assert_eq!(count.load(Ordering::Relaxed), 1);
    assert_eq!(poll(send.as_mut(), &waker), Poll::Ready(Err(Cancelled)));
    assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::Cancel));
    assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::Cancel));
    assert_eq!(
        poll_now(end.send(message("r3"))),
        Poll::Ready(Err(Cancelled))
    );
}

/// The shard sends a response while a byte of the router's credit is left,
/// and the response takes its length and its prefix, even past the credit.
/// The next waits until the router has granted more than that, which wakes it.
#[test]
fn test_shard_end_send_waits_for_credit() {
    let (caller, end) = open(head(READ), Some(message("m")));
    let messages = [taking(RESPONSE_CREDIT - 1), taking(100), taking(10)];
    for message in &messages[..2] {
        assert_eq!(poll_now(end.send(message.clone())), Poll::Ready(Ok(())));
    }
    let (count, waker) = counting_waker();
    let mut send = pin!(end.send(messages[2].clone()));
    assert_eq!(poll(send.as_mut(), &waker), Poll::Pending);
    caller.grant(90);
    caller.grant(9);
    assert_eq!(count.load(Ordering::Relaxed), 0);
    assert_eq!(poll(send.as_mut(), &waker), Poll::Pending);
    caller.grant(1);
    assert_eq!(count.load(Ordering::Relaxed), 1);
    assert_eq!(poll(send.as_mut(), &waker), Poll::Ready(Ok(())));
    assert_eq!(poll_now(end.send(message("d"))), Poll::Pending);
    for expected in messages {
        let next = poll_now(caller.next());
        assert_eq!(next, Poll::Ready(ToCaller::Message(expected)));
    }
}

/// The router reads the response messages, then the status, and each wakes
/// it.
#[test]
fn test_shard_end_close_ends_the_call_after_the_messages() {
    let (caller, end) = open(head(READ), Some(message("m")));
    let (count, waker) = counting_waker();
    let mut next = pin!(caller.next());
    assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
    assert_eq!(poll_now(end.send(message("a"))), Poll::Ready(Ok(())));
    assert_eq!(count.load(Ordering::Relaxed), 1);
    assert_eq!(
        poll(next.as_mut(), &waker),
        Poll::Ready(ToCaller::Message(message("a")))
    );
    let mut next = pin!(caller.next());
    assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
    let status = Status::new(Code::Aborted, "done");
    end.close(status.clone());
    assert_eq!(count.load(Ordering::Relaxed), 2);
    assert_eq!(
        poll(next.as_mut(), &waker),
        Poll::Ready(ToCaller::Close(status))
    );
}

/// The router reads the response messages that the shard sent before it
/// closed the stream, then the status.
#[test]
fn test_shard_end_close_keeps_the_messages_sent() {
    let (caller, end) = open(head(READ), Some(message("m")));
    assert_eq!(poll_now(end.send(message("a"))), Poll::Ready(Ok(())));
    let status = Status::new(Code::Aborted, "done");
    end.close(status.clone());
    let next = poll_now(caller.next());
    assert_eq!(next, Poll::Ready(ToCaller::Message(message("a"))));
    assert_eq!(
        poll_now(caller.next()),
        Poll::Ready(ToCaller::Close(status))
    );
}

/// A shard that drops a call without a status ends it with `Internal`, which
/// wakes the router.
#[test]
fn test_shard_end_drop_ends_the_call_with_internal() {
    let (caller, end) = open(head(READ), Some(message("m")));
    let (count, waker) = counting_waker();
    let mut next = pin!(caller.next());
    assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
    drop(end);
    assert_eq!(count.load(Ordering::Relaxed), 1);
    let status = Status::new(Code::Internal, "the shard ended the call without a status");
    assert_eq!(
        poll(next.as_mut(), &waker),
        Poll::Ready(ToCaller::Close(status))
    );
}

/// An end that waits again, from another task, is woken in that task.
#[test]
fn test_stream_wakes_the_last_waker() {
    let (caller, end) = open(head(REPLICATE), None);
    let (first, first_waker) = counting_waker();
    let (second, second_waker) = counting_waker();
    let mut next = pin!(end.next());
    assert_eq!(poll(next.as_mut(), &first_waker), Poll::Pending);
    assert_eq!(poll(next.as_mut(), &second_waker), Poll::Pending);
    end.grant(1);
    caller.send(message("a"));
    let counts = (
        first.load(Ordering::Relaxed),
        second.load(Ordering::Relaxed),
    );
    assert_eq!(counts, (0, 1));
}

#[test]
fn test_shard_end_head() {
    let mut head = head(REPLICATE);
    head.metadata
        .insert("shard-id", HeaderValue::from_static("7"));
    let (_caller, end) = open(head, None);
    let head = end.head();
    assert_eq!(head.method.name, "Replicate");
    assert_eq!((head.shard, head.term), (7, Some(3)));
    assert_eq!(head.metadata["shard-id"], "7");
    assert_eq!(head.deadline, Some(Instant::default()));
}

/// What a frame carries can go to another core.
#[test]
fn test_frames_are_send() {
    fn send<T: Send>() {}
    send::<Open>();
    send::<ToShard>();
    send::<ToCaller>();
}

/// Once its queues have room, a stream passes messages both ways without
/// allocating.
#[test]
fn test_stream_allocations() {
    let (caller, end) = open(head(REPLICATE), None);
    let request = message("request");
    let response = message("response");
    let round = || {
        end.grant(1);
        assert_eq!(poll_now(caller.credit()), Poll::Ready(()));
        caller.send(request.clone());
        assert_eq!(
            poll_now(end.next()),
            Poll::Ready(ToShard::Message(request.clone()))
        );
        assert_eq!(poll_now(end.send(response.clone())), Poll::Ready(Ok(())));
        assert_eq!(
            poll_now(caller.next()),
            Poll::Ready(ToCaller::Message(response.clone()))
        );
        caller.grant(credit_of(&response));
    };
    round();
    let (n, ()) = allocations(|| (0..100).for_each(|_| round()));
    assert_eq!(n, 0);
}

const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";

/// The head of a call to the method of `path`, of shard 7 and term 3.
fn head(path: &str) -> Open {
    let port = if path.starts_with("/io.oxia") {
        Port::Public
    } else {
        Port::Internal
    };
    Open {
        method: find(port, path).unwrap(),
        shard: 7,
        term: Some(3),
        metadata: HeaderMap::new(),
        deadline: Some(Instant::default()),
    }
}

fn message(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

/// A response message that takes `credit` bytes, with its prefix of 5.
fn taking(credit: i64) -> Bytes {
    Bytes::from(vec![0; usize::try_from(credit).unwrap() - 5])
}

/// Polls `future` once, with a waker that does nothing.
fn poll_now<F: Future>(future: F) -> Poll<F::Output> {
    poll(pin!(future), Waker::noop())
}

fn poll<F: Future>(future: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(waker))
}

/// A waker that counts how many times it is woken.
fn counting_waker() -> (Arc<AtomicUsize>, Waker) {
    struct Counting(Arc<AtomicUsize>);
    impl Wake for Counting {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let count = Arc::new(AtomicUsize::new(0));
    let waker = Waker::from(Arc::new(Counting(Arc::clone(&count))));
    (count, waker)
}

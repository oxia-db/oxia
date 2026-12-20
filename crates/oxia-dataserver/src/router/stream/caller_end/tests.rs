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

use std::pin::pin;
use std::sync::atomic::Ordering;
use std::task::Poll;

use crate::router::stream::tests::fixtures::{
    READ, REPLICATE, counting_waker, head, message, on_one_core_and_two, poll, poll_now, taking,
};
use crate::router::stream::{Cancelled, RESPONSE_CREDIT, ToShard};

/// The router passes a request message of a stream only with the shard's
/// credit, which wakes it, and which adds up.
#[test]
fn test_caller_end_credit_waits_for_the_shard() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(REPLICATE), None);
        let (count, waker) = counting_waker();
        let mut credit = pin!(caller.credit());
        assert_eq!(poll(credit.as_mut(), &waker), Poll::Pending);
        end.grant(1);
        end.grant(1);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(poll(credit.as_mut(), &waker), Poll::Ready(()));
        caller.send(message("a"));
        assert_eq!(poll_now(caller.credit()), Poll::Ready(()));
        caller.send(message("b"));
        assert_eq!(poll_now(caller.credit()), Poll::Pending);
    });
}

/// The shard reads the request messages in order, then the end of the
/// request, and each wakes it.
#[test]
fn test_caller_end_send_wakes_the_shard() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(REPLICATE), None);
        let (count, waker) = counting_waker();
        let mut next = pin!(end.next());
        assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
        end.grant(2);
        cores.deliver();
        caller.send(message("a"));
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(
            poll(next.as_mut(), &waker),
            Poll::Ready(ToShard::Message(message("a")))
        );
        caller.send(message("b"));
        cores.deliver();
        assert_eq!(
            poll_now(end.next()),
            Poll::Ready(ToShard::Message(message("b")))
        );
        let mut next = pin!(end.next());
        assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
        caller.half_close();
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 2);
        assert_eq!(poll(next.as_mut(), &waker), Poll::Ready(ToShard::HalfClose));
        // The end of the request is read once
        let mut next = pin!(end.next());
        assert_eq!(poll(next.as_mut(), &waker), Poll::Pending);
        drop(caller);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 3);
        assert_eq!(poll(next.as_mut(), &waker), Poll::Ready(ToShard::Cancel));
    });
}

/// The credit that the router grants reaches the shard once it amounts to
/// half of what a stream starts with: a shard that is out of credit waits
/// until some is left then, and no longer.
#[test]
fn test_caller_end_grant_passes_half_of_the_credit_at_once() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(READ), Some(message("m")));
        let first = taking(RESPONSE_CREDIT + RESPONSE_CREDIT / 2);
        assert_eq!(poll_now(end.send(first)), Poll::Ready(Ok(())));
        let (count, waker) = counting_waker();
        let mut send = pin!(end.send(message("next")));
        assert_eq!(poll(send.as_mut(), &waker), Poll::Pending);
        // What was taken over the credit, and no more: none is left
        caller.grant(RESPONSE_CREDIT / 2);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 0);
        assert_eq!(poll(send.as_mut(), &waker), Poll::Pending);
        caller.grant(RESPONSE_CREDIT / 2 - 1);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 0);
        caller.grant(1);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(poll(send.as_mut(), &waker), Poll::Ready(Ok(())));
    });
}

/// A stream that the router drops is cancelled: the shard reads the cancel
/// before the messages left, and again after, and a send that waits for
/// credit fails.
#[test]
fn test_caller_end_drop_cancels_the_stream() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(REPLICATE), None);
        end.grant(1);
        cores.deliver();
        caller.send(message("unread"));
        let first = taking(RESPONSE_CREDIT);
        assert_eq!(poll_now(end.send(first)), Poll::Ready(Ok(())));
        let (count, waker) = counting_waker();
        let mut send = pin!(end.send(message("r2")));
        assert_eq!(poll(send.as_mut(), &waker), Poll::Pending);
        drop(caller);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(poll(send.as_mut(), &waker), Poll::Ready(Err(Cancelled)));
        assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::Cancel));
        assert_eq!(poll_now(end.next()), Poll::Ready(ToShard::Cancel));
        assert_eq!(
            poll_now(end.send(message("r3"))),
            Poll::Ready(Err(Cancelled))
        );
    });
}

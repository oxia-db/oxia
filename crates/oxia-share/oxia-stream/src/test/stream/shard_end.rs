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

use http::HeaderValue;
use oxia_error::{Code, Status};
use oxia_rt::Instant;

use crate::stream::tests::fixtures::{
    READ, REPLICATE, counting_waker, head, message, on_one_core_and_two, poll, poll_now, taking,
};
use crate::stream::{RESPONSE_CREDIT, ToCaller, ToShard};

#[test]
fn test_shard_end_head() {
    on_one_core_and_two(|cores| {
        let mut head = head(REPLICATE);
        head.metadata
            .insert("shard-id", HeaderValue::from_static("7"));
        let (_caller, end) = cores.open(head, None);
        let head = end.head();
        assert_eq!(head.method.name, "Replicate");
        assert_eq!((head.shard, head.term), (7, Some(3)));
        assert_eq!(head.metadata["shard-id"], "7");
        assert_eq!(head.deadline, Some(Instant::default()));
    });
}

/// A shard that waits for the cancel of a call still reads the frames that come
/// before it, and the cancel wakes it.
#[test]
fn test_shard_end_cancelled_leaves_the_frames() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(REPLICATE), None);
        let (count, waker) = counting_waker();
        let mut cancelled = pin!(end.cancelled());
        assert!(poll(cancelled.as_mut(), &waker).is_pending());
        end.grant(1);
        cores.deliver();
        assert!(poll_now(caller.credit()).is_ready());
        caller.send(message("a"));
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert!(poll(cancelled.as_mut(), &waker).is_pending());
        let next = poll_now(end.next());
        assert_eq!(next, Poll::Ready(ToShard::Message(message("a"))));
        drop(caller);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 2);
        assert!(poll(cancelled.as_mut(), &waker).is_ready());
    });
}

/// The shard sends a response while a byte of the router's credit is left,
/// and the response takes its length and its prefix, even past the credit.
/// The next one waits.
#[test]
fn test_shard_end_send_waits_for_credit() {
    on_one_core_and_two(|cores| {
        for first in [RESPONSE_CREDIT - 1, RESPONSE_CREDIT] {
            let (caller, end) = cores.open(head(READ), Some(message("m")));
            let messages = [taking(first), message("second")];
            assert_eq!(poll_now(end.send(messages[0].clone())), Poll::Ready(Ok(())));
            let left = first < RESPONSE_CREDIT;
            let second = poll_now(end.send(messages[1].clone()));
            assert_eq!(second.is_ready(), left);
            assert_eq!(poll_now(end.send(message("third"))), Poll::Pending);
            cores.deliver();
            for expected in &messages[..1 + usize::from(left)] {
                let next = poll_now(caller.next());
                assert_eq!(
                    format!("{next:?}"),
                    format!("{:?}", Poll::Ready(ToCaller::Message(expected.clone())))
                );
            }
            assert!(poll_now(caller.next()).is_pending());
        }
    });
}

/// The router reads the response messages, then the status, and each wakes
/// it.
#[test]
fn test_shard_end_close_ends_the_call_after_the_messages() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(READ), Some(message("m")));
        let (count, waker) = counting_waker();
        let mut next = pin!(caller.next());
        assert!(poll(next.as_mut(), &waker).is_pending());
        assert_eq!(poll_now(end.send(message("a"))), Poll::Ready(Ok(())));
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(
            format!("{:?}", poll(next.as_mut(), &waker)),
            format!("{:?}", Poll::Ready(ToCaller::Message(message("a"))))
        );
        let mut next = pin!(caller.next());
        assert!(poll(next.as_mut(), &waker).is_pending());
        let status = Status::new(Code::Aborted, "done");
        end.close(status.clone());
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 2);
        assert_eq!(
            format!("{:?}", poll(next.as_mut(), &waker)),
            format!("{:?}", Poll::Ready(ToCaller::Close(status)))
        );
    });
}

/// The router reads the response messages that the shard sent before it
/// closed the stream, then the status.
#[test]
fn test_shard_end_close_keeps_the_messages_sent() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(READ), Some(message("m")));
        assert_eq!(poll_now(end.send(message("a"))), Poll::Ready(Ok(())));
        let status = Status::new(Code::Aborted, "done");
        end.close(status.clone());
        cores.deliver();
        let next = poll_now(caller.next());
        assert_eq!(
            format!("{next:?}"),
            format!("{:?}", Poll::Ready(ToCaller::Message(message("a"))))
        );
        assert_eq!(
            format!("{:?}", poll_now(caller.next())),
            format!("{:?}", Poll::Ready(ToCaller::Close(status)))
        );
    });
}

/// A shard that drops a call without a status ends it with `Internal`, which
/// wakes the router.
#[test]
fn test_shard_end_drop_ends_the_call_with_internal() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(READ), Some(message("m")));
        let (count, waker) = counting_waker();
        let mut next = pin!(caller.next());
        assert!(poll(next.as_mut(), &waker).is_pending());
        drop(end);
        cores.deliver();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        let status = Status::new(Code::Internal, "the shard ended the call without a status");
        assert_eq!(
            format!("{:?}", poll(next.as_mut(), &waker)),
            format!("{:?}", Poll::Ready(ToCaller::Close(status)))
        );
    });
}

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

//! The frames of a call that the router passes to the shard of the call, and
//! back ([routing](../../../../../docs/rust/3-routing.md) §4, §8): the head
//! of the call, its request messages, the end of its request, or its cancel,
//! to the shard; its response messages, and its status, back; and the credit
//! that each side grants the other.
//!
//! A call that the router passes on is a stream with two ends: the router's,
//! [`CallerEnd`], and the shard's, [`ShardEnd`]. Both are on the one core
//! that runs every shard, and share the state of the stream: a frame is a
//! change of it, which wakes the other end. What a frame carries, the head
//! and the messages and the status, is `Send`, for the cores to pass it
//! between them.
//!
//! The credit bounds what a stream holds. The router reads a request message
//! from the client only with the credit of the shard, in messages, so that
//! the others keep their window in HTTP/2 and hold the client back. The shard
//! sends a response only with the credit of the router, in bytes, which the
//! router grants as HTTP/2 takes the responses: no message is copied, and no
//! queue grows past the credit by more than a message.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http::HeaderMap;
use oxia_common::rpc::grpc::{Code, PREFIX_LEN, Status};
use oxia_runtime::Instant;

use super::method::Method;

#[cfg(test)]
mod tests;

/// The credit that a stream starts with for its responses, in bytes: what
/// grpc-go lets the `Send`s of a stream have on their way to the connection,
/// its `defaultWriteQuota`. As there, a message of any size goes while some
/// credit is left.
pub const RESPONSE_CREDIT: i64 = 64 * 1024;

/// The credit that the response `message` takes, as grpc-go counts it: its
/// length, with gRPC's prefix.
pub fn credit_of(message: &Bytes) -> i64 {
    (PREFIX_LEN + message.len()) as i64
}

/// The head of a stream: what the shard serves the call by.
#[derive(Debug)]
pub struct Open {
    /// The method that the call names.
    pub method: &'static Method,
    /// The shard of the call.
    pub shard: i64,
    /// The term of a replication stream, from its headers: -1 from a leader
    /// that predates them.
    pub term: Option<i64>,
    /// The headers of the call, as the client sent them.
    pub metadata: HeaderMap,
    /// When the call's deadline passes, if its client set one: the router's
    /// end cancels the stream then.
    pub deadline: Option<Instant>,
}

/// A frame that the shard reads. The credit for its responses isn't one: the
/// shard's end counts it.
#[derive(Debug, PartialEq)]
pub enum ToShard {
    /// A request message.
    Message(Bytes),
    /// The client has sent all its request messages.
    HalfClose,
    /// The client is gone: it reset the call, or its deadline passed, or the
    /// connection broke. What the stream still held is dropped.
    Cancel,
}

/// A frame that the router reads. The credit for its requests isn't one: the
/// router's end counts it.
#[derive(Debug, PartialEq)]
pub enum ToCaller {
    /// A response message.
    Message(Bytes),
    /// The status that the call ends with, after the response messages.
    Close(Status),
}

/// The shard's end of a stream was cancelled: the client is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cancelled;

/// Opens a stream for the call of `head`. A method whose request is one
/// message has its `request`, which the router has read, and its end: the
/// shard reads both at once. Otherwise the router reads the request messages
/// as the shard grants credit for them.
pub fn open(head: Open, request: Option<Bytes>) -> (CallerEnd, ShardEnd) {
    let half_closed = request.is_some();
    let state = Rc::new(RefCell::new(Stream {
        requests: request.into_iter().collect(),
        request_end: if half_closed {
            RequestEnd::Ended
        } else {
            RequestEnd::Open
        },
        cancelled: false,
        request_credit: 0,
        reader: None,
        sender: None,
        responses: VecDeque::new(),
        status: None,
        response_credit: RESPONSE_CREDIT,
        caller: None,
    }));
    let caller = CallerEnd {
        state: Rc::clone(&state),
    };
    (caller, ShardEnd { head, state })
}

/// The state of a stream, which its two ends share.
///
/// The stream owns it: [`open`] makes it for its two ends, and the last of
/// them to go drops it. Each end changes it only through its own methods,
/// which hold no borrow of it across a wait: one end grants a credit, and the
/// other takes it.
#[derive(Debug)]
struct Stream {
    /// The request messages that the shard hasn't read.
    requests: VecDeque<Bytes>,
    request_end: RequestEnd,
    /// Whether the router's end is gone.
    cancelled: bool,
    /// The request messages that the router may still pass on.
    request_credit: u32,
    /// The waker of the shard's task that waits for a frame.
    reader: Option<Waker>,
    /// The waker of the shard's task that waits for credit to send.
    sender: Option<Waker>,
    /// The response messages that the router hasn't read.
    responses: VecDeque<Bytes>,
    /// The status that the stream ended with, until the router reads it.
    status: Option<Status>,
    /// The bytes of the responses that the shard may still send: below zero
    /// after a message that took more than was left.
    response_credit: i64,
    /// The waker of the router's task, which waits for a frame or for credit.
    caller: Option<Waker>,
}

/// Where the request of a stream is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequestEnd {
    /// The client may send more messages.
    Open,
    /// The client has sent them all: the shard reads it after the messages.
    Ended,
    /// The shard has read the end.
    Read,
}

/// The router's end of a stream: the call that it passed to the shard.
/// Dropped before the shard closes the stream, it cancels it.
#[derive(Debug)]
pub struct CallerEnd {
    state: Rc<RefCell<Stream>>,
}

impl CallerEnd {
    /// Waits for the shard to grant credit for a request message.
    pub async fn credit(&self) {
        poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            if state.request_credit > 0 {
                return Poll::Ready(());
            }
            register(&mut state.caller, cx);
            Poll::Pending
        })
        .await;
    }

    /// Passes a request message to the shard, with one of its credit, which
    /// [`credit`](Self::credit) has waited for.
    pub fn send(&self, message: Bytes) {
        let mut state = self.state.borrow_mut();
        state.request_credit -= 1;
        state.requests.push_back(message);
        wake(&mut state.reader);
    }

    /// Tells the shard that the client has sent all its request messages.
    pub fn half_close(&self) {
        let mut state = self.state.borrow_mut();
        state.request_end = RequestEnd::Ended;
        wake(&mut state.reader);
    }

    /// The next frame of the shard: a response message, or the status that
    /// ends the call.
    pub async fn next(&self) -> ToCaller {
        poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            if let Some(message) = state.responses.pop_front() {
                return Poll::Ready(ToCaller::Message(message));
            }
            if let Some(status) = state.status.take() {
                return Poll::Ready(ToCaller::Close(status));
            }
            register(&mut state.caller, cx);
            Poll::Pending
        })
        .await
    }

    /// Grants the shard `credit` more for its responses: that of the messages
    /// that HTTP/2 has taken ([`credit_of`]).
    pub fn grant(&self, credit: i64) {
        let mut state = self.state.borrow_mut();
        state.response_credit += credit;
        if state.response_credit > 0 {
            wake(&mut state.sender);
        }
    }
}

impl Drop for CallerEnd {
    fn drop(&mut self) {
        let mut state = self.state.borrow_mut();
        state.cancelled = true;
        wake(&mut state.reader);
        wake(&mut state.sender);
    }
}

/// The shard's end of a stream: a call that the router passed to it.
/// Dropped before [`close`](Self::close), it ends the call with `Internal`:
/// a shard that stops serving its calls answers them as the Go server does.
#[derive(Debug)]
pub struct ShardEnd {
    head: Open,
    state: Rc<RefCell<Stream>>,
}

impl ShardEnd {
    /// The head of the call.
    pub fn head(&self) -> &Open {
        &self.head
    }

    /// The next frame of the router: a request message, the end of the
    /// request, or the cancel of the call, which comes before what the stream
    /// still holds, and again after.
    pub async fn next(&self) -> ToShard {
        poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            if state.cancelled {
                return Poll::Ready(ToShard::Cancel);
            }
            if let Some(message) = state.requests.pop_front() {
                return Poll::Ready(ToShard::Message(message));
            }
            if state.request_end == RequestEnd::Ended {
                state.request_end = RequestEnd::Read;
                return Poll::Ready(ToShard::HalfClose);
            }
            register(&mut state.reader, cx);
            Poll::Pending
        })
        .await
    }

    /// Grants the router `credit` more request messages.
    pub fn grant(&self, credit: u32) {
        let mut state = self.state.borrow_mut();
        state.request_credit += credit;
        wake(&mut state.caller);
    }

    /// Sends a response message, once some of the router's credit is left,
    /// however little: the message takes all of its own.
    pub async fn send(&self, message: Bytes) -> Result<(), Cancelled> {
        poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            if state.cancelled {
                return Poll::Ready(Err(Cancelled));
            }
            if state.response_credit <= 0 {
                register(&mut state.sender, cx);
                return Poll::Pending;
            }
            Poll::Ready(Ok(()))
        })
        .await?;
        let mut state = self.state.borrow_mut();
        state.response_credit -= credit_of(&message);
        state.responses.push_back(message);
        wake(&mut state.caller);
        Ok(())
    }

    /// Ends the call with `status`, after the response messages sent.
    pub fn close(self, status: Status) {
        self.state.borrow_mut().status = Some(status);
    }
}

impl Drop for ShardEnd {
    fn drop(&mut self) {
        let mut state = self.state.borrow_mut();
        let message = "the shard ended the call without a status";
        state
            .status
            .get_or_insert_with(|| Status::new(Code::Internal, message));
        wake(&mut state.caller);
    }
}

/// Keeps the waker of `cx` in `slot`, unless it is there already.
fn register(slot: &mut Option<Waker>, cx: &Context<'_>) {
    if !slot
        .as_ref()
        .is_some_and(|waker| waker.will_wake(cx.waker()))
    {
        *slot = Some(cx.waker().clone());
    }
}

/// Wakes the waker in `slot`, if any.
fn wake(slot: &mut Option<Waker>) {
    if let Some(waker) = slot.take() {
        waker.wake();
    }
}

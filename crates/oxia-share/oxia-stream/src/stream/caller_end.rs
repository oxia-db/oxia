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
//! A caller of the tests: it calls a shard on its own thread, without a
//! server.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use oxia_error::Status;
use oxia_rpc::grpc::PREFIX_LEN;

use super::shard_end::{ShardEnd, Shared, Wire};
use super::stream::Open;

/// The bytes of the responses that a [`CallerEnd`] lets the shard send before
/// it grants more.
pub const RESPONSE_CREDIT: i64 = 64 * 1024;

/// The credit that the response `message` takes: its length, with gRPC's
/// prefix.
#[must_use]
pub fn credit_of(message: &Bytes) -> i64 {
    (PREFIX_LEN + message.len()) as i64
}

/// A frame that the caller reads.
#[derive(Debug, PartialEq)]
pub enum ToCaller {
    /// A response message.
    Message(Bytes),
    /// The status that the call ends with, after the response messages.
    Close(Status),
}

/// Opens a call of `head` to a shard on this thread, with its `request` and
/// its end if its method takes one message, and returns its two ends.
#[must_use]
pub fn open(head: Open, request: Option<Bytes>) -> (CallerEnd, ShardEnd) {
    let shared = Shared::new(Wire::Local(Local::default()), request);
    let caller = CallerEnd {
        shared: Rc::clone(&shared),
    };
    (caller, ShardEnd { head, shared })
}

/// The caller's end of a call. Dropped before the shard ends the call, it
/// cancels it.
pub struct CallerEnd {
    shared: Rc<Shared>,
}

/// What a caller and a shard pass each other.
pub(super) struct Local {
    requests: RefCell<VecDeque<Option<Bytes>>>,
    responses: RefCell<VecDeque<ToCaller>>,
    /// The request messages that the caller may still send.
    request_credit: Cell<u32>,
    response_credit: Cell<i64>,
    reader: Cell<Option<Waker>>,
    sender: Cell<Option<Waker>>,
    caller: Cell<Vec<Waker>>,
}

impl Default for Local {
    fn default() -> Self {
        Local {
            requests: RefCell::default(),
            responses: RefCell::default(),
            request_credit: Cell::new(0),
            response_credit: Cell::new(RESPONSE_CREDIT),
            reader: Cell::default(),
            sender: Cell::default(),
            caller: Cell::default(),
        }
    }
}

impl Local {
    pub(super) fn grant(&self, credit: u32) {
        self.request_credit.set(self.request_credit.get() + credit);
        self.wake_caller();
    }

    pub(super) fn poll_request(&self, cx: &mut Context<'_>) -> Poll<Option<Bytes>> {
        if let Some(request) = self.requests.borrow_mut().pop_front() {
            return Poll::Ready(request);
        }
        self.reader.set(Some(cx.waker().clone()));
        Poll::Pending
    }

    pub(super) fn poll_send(&self, cx: &mut Context<'_>, message: &mut Option<Bytes>) -> Poll<()> {
        if self.response_credit.get() <= 0 {
            self.sender.set(Some(cx.waker().clone()));
            return Poll::Pending;
        }
        let message = message.take().expect("sent once");
        self.response_credit
            .set(self.response_credit.get() - credit_of(&message));
        self.push(ToCaller::Message(message));
        Poll::Ready(())
    }

    pub(super) fn close(&self, status: Status) {
        self.push(ToCaller::Close(status));
    }

    fn push(&self, frame: ToCaller) {
        self.responses.borrow_mut().push_back(frame);
        self.wake_caller();
    }

    fn wake_caller(&self) {
        for waker in self.caller.take() {
            waker.wake();
        }
    }

    fn wait(&self, cx: &Context<'_>) {
        let mut wakers = self.caller.take();
        wakers.push(cx.waker().clone());
        self.caller.set(wakers);
    }
}

impl CallerEnd {
    fn local(&self) -> &Local {
        match &self.shared.wire {
            Wire::Local(local) => local,
            Wire::Call(_) => unreachable!("a caller of the tests has no call"),
        }
    }

    /// Waits for the shard to grant credit for a request message.
    pub async fn credit(&self) {
        poll_fn(|cx| {
            if self.local().request_credit.get() > 0 {
                return Poll::Ready(());
            }
            self.local().wait(cx);
            Poll::Pending
        })
        .await;
    }

    /// Passes a request message to the shard, with one of its credit, which
    /// [`credit`](Self::credit) has waited for.
    pub fn send(&self, message: Bytes) {
        let credit = &self.local().request_credit;
        credit.set(credit.get() - 1);
        self.request(Some(message));
    }

    /// Tells the shard that the client has sent all its request messages.
    pub fn half_close(&self) {
        self.request(None);
    }

    fn request(&self, request: Option<Bytes>) {
        self.local().requests.borrow_mut().push_back(request);
        if let Some(waker) = self.local().reader.take() {
            waker.wake();
        }
    }

    /// The next frame of the shard: a response message, or the status that
    /// ends the call.
    pub async fn next(&self) -> ToCaller {
        poll_fn(|cx| {
            if let Some(frame) = self.local().responses.borrow_mut().pop_front() {
                return Poll::Ready(frame);
            }
            self.local().wait(cx);
            Poll::Pending
        })
        .await
    }

    /// Lets the shard send `credit` more bytes of responses.
    pub fn grant(&self, credit: i64) {
        let left = &self.local().response_credit;
        left.set(left.get() + credit);
        if let Some(waker) = self.local().sender.take() {
            waker.wake();
        }
    }
}

impl fmt::Debug for CallerEnd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallerEnd").finish_non_exhaustive()
    }
}

impl Drop for CallerEnd {
    fn drop(&mut self) {
        self.shared.cancel();
    }
}

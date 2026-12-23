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
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use oxia_error::{Code, Status};
use oxia_rpc::grpc_server::{Requests, Responses};

#[cfg(any(test, feature = "test-util"))]
use super::caller_end::Local;
use super::stream::{Cancelled, Open, ToShard};

/// The shard's end of a call. Dropped before [`close`](Self::close), it ends
/// the call with `Internal`: a shard that stops serving its calls answers them
/// as the Go server does.
pub struct ShardEnd {
    pub(super) head: Open,
    pub(super) shared: Rc<Shared>,
}

/// Serves the call of `head`, on the task of the call: gives `open` the
/// shard's end of it, and returns the status that the shard ends it with. A
/// method whose request is one message has its `request`, already read.
///
/// Dropped, as the client goes away, it cancels the call.
pub async fn serve(
    head: Open,
    request: Option<Bytes>,
    requests: Requests,
    responses: Responses,
    open: impl FnOnce(ShardEnd),
) -> Status {
    let wire = Wire::Call(CallWire {
        requests: RefCell::new(Some(requests)),
        responses: RefCell::new(Some(responses)),
    });
    let shared = Shared::new(wire, request);
    let caller = Caller(Rc::clone(&shared));
    open(ShardEnd { head, shared });
    poll_fn(|cx| caller.0.poll_status(cx)).await
}

/// The task of the call. Dropped before the shard ends the call, it cancels
/// it.
struct Caller(Rc<Shared>);

impl Drop for Caller {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// What the two tasks of a call share: the call's own, and the shard's.
pub(super) struct Shared {
    pub(super) wire: Wire,
    /// The frames that came with the call.
    frames: RefCell<VecDeque<ToShard>>,
    /// The request messages that the shard may still read.
    granted: Cell<u32>,
    /// Whether the call has no more frames, but its cancel.
    read: Cell<bool>,
    /// Whether the call has ended: the shard ended it, or the client is gone.
    over: Cell<bool>,
    /// The status that the shard ended the call with, until it is taken.
    status: Cell<Option<Status>>,
    /// The waker of the task of the call.
    caller: Cell<Option<Waker>>,
    /// The waker of the shard's task that waits for a frame.
    reader: Cell<Option<Waker>>,
    /// The waker of the shard's task that sends.
    sender: Cell<Option<Waker>>,
}

/// What a call reads from, and sends to.
pub(super) enum Wire {
    Call(CallWire),
    /// A caller of the tests, on the same thread.
    #[cfg(any(test, feature = "test-util"))]
    Local(Local),
}

/// The messages of a call, until it ends.
pub(super) struct CallWire {
    requests: RefCell<Option<Requests>>,
    /// None too while a send has them.
    responses: RefCell<Option<Responses>>,
}

impl Shared {
    pub(super) fn new(wire: Wire, request: Option<Bytes>) -> Rc<Self> {
        let read = request.is_some();
        let mut frames = VecDeque::new();
        if let Some(request) = request {
            frames.extend([ToShard::Message(request), ToShard::HalfClose]);
        }
        Rc::new(Shared {
            wire,
            frames: RefCell::new(frames),
            granted: Cell::new(0),
            read: Cell::new(read),
            over: Cell::new(false),
            status: Cell::new(None),
            caller: Cell::new(None),
            reader: Cell::new(None),
            sender: Cell::new(None),
        })
    }

    /// The status that the shard ends the call with.
    fn poll_status(&self, cx: &mut Context<'_>) -> Poll<Status> {
        if let Some(status) = self.status.take() {
            return Poll::Ready(status);
        }
        self.caller.set(Some(cx.waker().clone()));
        Poll::Pending
    }

    /// Ends the call with `status`, unless it has ended.
    fn end(&self, status: impl FnOnce() -> Status) {
        if self.over.get() {
            return;
        }
        let status = status();
        match &self.wire {
            Wire::Call(_) => self.status.set(Some(status)),
            #[cfg(any(test, feature = "test-util"))]
            Wire::Local(local) => local.close(status),
        }
        self.finish();
        wake(&self.caller);
    }

    /// Cancels the call, unless it has ended.
    pub(super) fn cancel(&self) {
        self.finish();
    }

    /// Drops what is left of the call, and wakes the tasks of the shard.
    fn finish(&self) {
        self.over.set(true);
        self.frames.take();
        match &self.wire {
            Wire::Call(call) => drop((call.requests.take(), call.responses.take())),
            #[cfg(any(test, feature = "test-util"))]
            Wire::Local(_) => {}
        }
        wake(&self.reader);
        wake(&self.sender);
    }

    /// The next frame of the call.
    fn poll_next(&self, cx: &mut Context<'_>) -> Poll<ToShard> {
        if self.over.get() {
            return Poll::Ready(ToShard::Cancel);
        }
        if let Some(frame) = self.frames.borrow_mut().pop_front() {
            return Poll::Ready(frame);
        }
        // For a grant, or for the end of the call
        self.reader.set(Some(cx.waker().clone()));
        if self.read.get() || self.granted.get() == 0 {
            return Poll::Pending;
        }
        let next = match &self.wire {
            Wire::Call(call) => {
                let mut requests = call.requests.borrow_mut();
                let requests = requests.as_mut().expect("the call isn't over");
                // Its read loses nothing when it is dropped
                let next = pin!(requests.next()).poll(cx);
                // Only the task of the call moves the messages between the
                // call and HTTP/2, and only the client wakes it otherwise
                wake(&self.caller);
                next
            }
            #[cfg(any(test, feature = "test-util"))]
            Wire::Local(local) => local.poll_request(cx).map(Ok),
        };
        match next {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(Some(message))) => {
                self.granted.set(self.granted.get() - 1);
                Poll::Ready(ToShard::Message(message))
            }
            Poll::Ready(Ok(None)) => {
                self.read.set(true);
                Poll::Ready(ToShard::HalfClose)
            }
            Poll::Ready(Err(status)) => {
                self.end(|| status);
                Poll::Ready(ToShard::Cancel)
            }
        }
    }
}

impl CallWire {
    /// Sends `message`, as the only send of the call meanwhile.
    async fn send(&self, shared: &Shared, message: Bytes) -> Result<(), Cancelled> {
        let mut lent = poll_fn(|cx| {
            if shared.over.get() {
                return Poll::Ready(Err(Cancelled));
            }
            if let Some(responses) = self.responses.take() {
                return Poll::Ready(Ok(Lent {
                    shared,
                    wire: self,
                    responses: Some(responses),
                }));
            }
            shared.sender.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await?;
        let sent = {
            let responses = lent.responses.as_mut().expect("lent until it drops");
            let mut sending = pin!(responses.send(message));
            poll_fn(|cx| {
                if shared.over.get() {
                    return Poll::Ready(Err(Cancelled));
                }
                shared.sender.set(Some(cx.waker().clone()));
                sending.as_mut().poll(cx).map(Ok)
            })
            .await?
        };
        drop(lent);
        // The message is only queued: the task of the call sends it
        wake(&shared.caller);
        sent.map_err(|status| {
            shared.end(|| status);
            Cancelled
        })
    }
}

/// The responses of a call, while a send has them.
struct Lent<'a> {
    shared: &'a Shared,
    wire: &'a CallWire,
    responses: Option<Responses>,
}

impl Drop for Lent<'_> {
    fn drop(&mut self) {
        if !self.shared.over.get() {
            self.wire.responses.replace(self.responses.take());
            wake(&self.shared.sender);
        }
    }
}

impl ShardEnd {
    /// The head of the call.
    #[must_use]
    pub fn head(&self) -> &Open {
        &self.head
    }

    /// The next frame of the call: a request message, once the shard has
    /// granted credit for it, the end of the request, which takes no credit
    /// but waits for some, or the cancel of the call, which comes before what
    /// the call still holds, and again after.
    pub async fn next(&self) -> ToShard {
        poll_fn(|cx| self.shared.poll_next(cx)).await
    }

    /// Lets the shard read `credit` more request messages.
    pub fn grant(&self, credit: u32) {
        let granted = &self.shared.granted;
        granted.set(granted.get().saturating_add(credit));
        #[cfg(any(test, feature = "test-util"))]
        if let Wire::Local(local) = &self.shared.wire {
            local.grant(credit);
        }
        wake(&self.shared.reader);
    }

    /// Sends a response message, once there is room for it.
    pub async fn send(&self, message: Bytes) -> Result<(), Cancelled> {
        let shared = &*self.shared;
        match &shared.wire {
            Wire::Call(call) => call.send(shared, message).await,
            #[cfg(any(test, feature = "test-util"))]
            Wire::Local(local) => {
                let mut message = Some(message);
                poll_fn(|cx| {
                    if shared.over.get() {
                        return Poll::Ready(Err(Cancelled));
                    }
                    shared.sender.set(Some(cx.waker().clone()));
                    local.poll_send(cx, &mut message).map(Ok)
                })
                .await
            }
        }
    }

    /// Ends the call with `status`, after the response messages sent.
    pub fn close(self, status: Status) {
        self.shared.end(|| status);
    }
}

impl fmt::Debug for ShardEnd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardEnd")
            .field("head", &self.head)
            .field("over", &self.shared.over.get())
            .finish_non_exhaustive()
    }
}

impl Drop for ShardEnd {
    fn drop(&mut self) {
        let message = "the shard ended the call without a status";
        self.shared.end(|| Status::new(Code::Internal, message));
    }
}

/// Wakes the waker in `slot`, if any.
fn wake(slot: &Cell<Option<Waker>>) {
    if let Some(waker) = slot.take() {
        waker.wake();
    }
}

#[cfg(test)]
#[path = "../test/stream/shard_end/mod.rs"]
mod tests;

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
//! [`CallerEnd`], on the core that accepted the call, and the shard's,
//! [`ShardEnd`], on the core that runs the shard, which may be the same one.
//! Each end reads its own half of the stream, which its core keeps in its
//! [`Streams`]: the frames that came for it, and the credit that it has.
//!
//! What an end passes to the other goes into the other's half: at once if
//! both are on one core, and else through the inbox of the other's core,
//! which then does the same. So the two cases run the same code, and the
//! cores share nothing but their inboxes.
//!
//! A router can be behind on where a shard runs
//! ([`shards`](super::shards)): a core that gets a call for a shard that it
//! doesn't run opens no end for it, and sends the call back.
//!
//! The credit bounds what a stream holds, in its halves and in the inboxes.
//! The router reads a request message from the client only with the credit of
//! the shard, in messages, so that the others keep their window in HTTP/2 and
//! hold the client back. The shard sends a response only with the credit of
//! the router, in bytes, which the router grants as HTTP/2 takes the
//! responses: no message is copied, and no stream holds more than the credit
//! and a message.

use std::cell::{RefCell, RefMut};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::mem;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http::HeaderMap;
use oxia_common::rpc::grpc::{Code, PREFIX_LEN, Status};
use oxia_runtime::Instant;
use slotmap::{SecondaryMap, SlotMap, new_key_type};

use super::inbox::{Sender, ToCore};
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
#[derive(Debug, PartialEq)]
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
    /// The core that the router named doesn't run the shard: the call comes
    /// back as the router opened it, its head and its request, and the stream
    /// ends with nothing else.
    NotHere(Box<(Open, Option<Bytes>)>),
}

/// The shard's end of a stream was cancelled: the client is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cancelled;

/// A core of a server, by its place among them, from 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreId(pub usize);

new_key_type! {
    /// A stream between two cores, or on one, as the core that accepted its
    /// call names it.
    struct StreamId;
}

/// What a core sends to another: something of a stream between the two.
#[derive(Debug)]
pub struct Letter {
    from: CoreId,
    stream: StreamId,
    content: Content,
}

#[derive(Debug)]
enum Content {
    /// A call to a shard of the core: its head, and its request, if its
    /// method takes one message.
    Open(Open, Option<Bytes>),
    Passed(Passed),
}

/// What an end of a stream passes to the half of the other.
#[derive(Debug)]
enum Passed {
    ToShard(ToShard),
    /// Room for more responses, in bytes.
    ResponseCredit(i64),
    ToCaller(ToCaller),
    /// Room for more request messages.
    RequestCredit(u32),
}

/// The streams that have an end on a core, or both: the halves that these
/// ends read.
///
/// The core owns it. An end borrows it to read its own half, and to pass
/// something to the other's, and no borrow lasts across a wait. The other
/// cores reach it only through the letters that its inbox hands to
/// [`take`](Self::take).
#[derive(Debug)]
pub struct Streams {
    core: CoreId,
    /// The senders to the inboxes of all the cores, in order. A core sends
    /// nothing to its own.
    inboxes: Vec<Sender<ToCore>>,
    /// The halves, by the core of the other end.
    halves: Vec<RefCell<Halves>>,
}

impl Streams {
    /// The streams of `core`, which has none yet, with the senders to the
    /// `inboxes` of all the cores, in order.
    #[must_use]
    pub fn new(core: CoreId, inboxes: Vec<Sender<ToCore>>) -> Rc<Self> {
        let halves = inboxes.iter().map(|_| RefCell::default()).collect();
        Rc::new(Streams {
            core,
            inboxes,
            halves,
        })
    }

    /// Opens a stream for the call of `head` to a shard of this core. A
    /// method whose request is one message has its `request`, which the router
    /// has read, and its end: the shard reads both at once. Otherwise the
    /// router reads the request messages as the shard grants credit for them.
    pub fn open_here(self: &Rc<Self>, head: Open, request: Option<Bytes>) -> (CallerEnd, ShardEnd) {
        let caller = self.caller_end(self.core);
        let end = self.shard_end(self.core, caller.stream, head, request);
        (caller, end)
    }

    /// Opens a stream for the call of `head` to a shard of `core`, another
    /// one, with its `request` as [`open_here`](Self::open_here) has it. The
    /// shard's end comes out of the [`take`](Self::take) of that core, if it
    /// runs the shard, and else the call comes back
    /// ([`NotHere`](ToCaller::NotHere)).
    pub fn open_on(self: &Rc<Self>, core: CoreId, head: Open, request: Option<Bytes>) -> CallerEnd {
        let caller = self.caller_end(core);
        self.send(core, caller.stream, Content::Open(head, request));
        caller
    }

    /// Takes a letter of another core. If it opens a stream, returns the
    /// shard of the call, which `running` gives by its id, and the shard's
    /// end. A call for a shard that the core doesn't run, for which `running`
    /// gives none, goes back to its router.
    pub fn take<S>(
        self: &Rc<Self>,
        letter: Letter,
        running: impl FnOnce(i64) -> Option<S>,
    ) -> Option<(S, ShardEnd)> {
        let Letter {
            from,
            stream,
            content,
        } = letter;
        match content {
            Content::Open(head, request) => {
                let Some(shard) = running(head.shard) else {
                    let call = Box::new((head, request));
                    self.pass(from, stream, Passed::ToCaller(ToCaller::NotHere(call)));
                    return None;
                };
                Some((shard, self.shard_end(from, stream, head, request)))
            }
            Content::Passed(passed) => {
                self.halves(from).take(stream, passed);
                None
            }
        }
    }

    /// The router's end of a new stream to a shard of `core`.
    fn caller_end(self: &Rc<Self>, core: CoreId) -> CallerEnd {
        let stream = self.halves(core).callers.insert(CallerHalf::default());
        CallerEnd {
            streams: Rc::clone(self),
            core,
            stream,
        }
    }

    /// The shard's end of the new stream `stream` of the router of `core`.
    fn shard_end(
        self: &Rc<Self>,
        core: CoreId,
        stream: StreamId,
        head: Open,
        request: Option<Bytes>,
    ) -> ShardEnd {
        let mut frames = VecDeque::new();
        if let Some(request) = request {
            frames.extend([ToShard::Message(request), ToShard::HalfClose]);
        }
        let half = ShardHalf {
            frames,
            credit: RESPONSE_CREDIT,
            reader: None,
            sender: None,
        };
        self.halves(core).shards.insert(stream, half);
        ShardEnd {
            streams: Rc::clone(self),
            core,
            stream,
            head,
        }
    }

    /// Passes something to the half of the other end of `stream`, on `core`.
    fn pass(&self, core: CoreId, stream: StreamId, passed: Passed) {
        if core == self.core {
            self.halves(core).take(stream, passed);
        } else {
            self.send(core, stream, Content::Passed(passed));
        }
    }

    fn send(&self, core: CoreId, stream: StreamId, content: Content) {
        self.inboxes[core.0].send(ToCore::Stream(Letter {
            from: self.core,
            stream,
            content,
        }));
    }

    fn halves(&self, core: CoreId) -> RefMut<'_, Halves> {
        self.halves[core.0].borrow_mut()
    }
}

/// The halves, on a core, of its streams with another, or with itself.
#[derive(Debug, Default)]
struct Halves {
    /// The halves of the routers, for calls to shards of the other core. The
    /// key of a half names its stream, and is never that of an earlier one,
    /// so what comes late for a stream that has ended finds no half.
    callers: SlotMap<StreamId, CallerHalf>,
    /// The halves of the shards, for calls that the other core accepted,
    /// until the shard ends the call or the router cancels it.
    shards: SecondaryMap<StreamId, ShardHalf>,
}

/// What a router reads of a stream.
#[derive(Debug, Default)]
struct CallerHalf {
    frames: VecDeque<ToCaller>,
    /// Whether the last frame has come, read or not: the status, or the call
    /// that came back. The shard has no end then.
    closed: bool,
    /// The request messages that the router may still pass on.
    credit: u32,
    /// The credit of the responses that HTTP/2 has taken, until the router
    /// grants it.
    taken: i64,
    /// The waker of the router's task, which waits for a frame or for credit.
    waker: Option<Waker>,
}

/// What a shard reads of a stream.
#[derive(Debug)]
struct ShardHalf {
    frames: VecDeque<ToShard>,
    /// The bytes of the responses that the shard may still send: below zero
    /// after a message that took more than was left.
    credit: i64,
    /// The waker of the shard's task that waits for a frame.
    reader: Option<Waker>,
    /// The waker of the shard's task that waits for credit to send.
    sender: Option<Waker>,
}

impl Halves {
    /// Puts what an end of `stream` passed into the half of the other, and
    /// wakes it, unless that end is gone.
    fn take(&mut self, stream: StreamId, passed: Passed) {
        match passed {
            Passed::ToShard(ToShard::Cancel) => {
                if let Some(mut half) = self.shards.remove(stream) {
                    wake(&mut half.reader);
                    wake(&mut half.sender);
                }
            }
            Passed::ToShard(frame) => {
                if let Some(half) = self.shards.get_mut(stream) {
                    half.frames.push_back(frame);
                    wake(&mut half.reader);
                }
            }
            Passed::ResponseCredit(credit) => {
                if let Some(half) = self.shards.get_mut(stream) {
                    half.credit += credit;
                    if half.credit > 0 {
                        wake(&mut half.sender);
                    }
                }
            }
            Passed::ToCaller(frame) => {
                if let Some(half) = self.callers.get_mut(stream) {
                    half.closed = !matches!(frame, ToCaller::Message(_));
                    half.frames.push_back(frame);
                    wake(&mut half.waker);
                }
            }
            Passed::RequestCredit(credit) => {
                if let Some(half) = self.callers.get_mut(stream) {
                    half.credit += credit;
                    wake(&mut half.waker);
                }
            }
        }
    }
}

/// The router's end of a stream: the call that it passed to the shard.
/// Dropped before the shard closes the stream, it cancels it.
#[derive(Debug)]
pub struct CallerEnd {
    streams: Rc<Streams>,
    /// The core of the shard.
    core: CoreId,
    stream: StreamId,
}

impl CallerEnd {
    /// Waits for the shard to grant credit for a request message.
    pub async fn credit(&self) {
        poll_fn(|cx| {
            let mut half = self.half();
            if half.credit > 0 {
                return Poll::Ready(());
            }
            register(&mut half.waker, cx);
            Poll::Pending
        })
        .await;
    }

    /// Passes a request message to the shard, with one of its credit, which
    /// [`credit`](Self::credit) has waited for.
    pub fn send(&self, message: Bytes) {
        self.half().credit -= 1;
        self.pass(Passed::ToShard(ToShard::Message(message)));
    }

    /// Tells the shard that the client has sent all its request messages.
    pub fn half_close(&self) {
        self.pass(Passed::ToShard(ToShard::HalfClose));
    }

    /// The next frame of the shard: a response message, or the status that
    /// ends the call. Or the call itself, which its core sent back, as the
    /// only one.
    pub async fn next(&self) -> ToCaller {
        poll_fn(|cx| {
            let mut half = self.half();
            if let Some(frame) = half.frames.pop_front() {
                return Poll::Ready(frame);
            }
            register(&mut half.waker, cx);
            Poll::Pending
        })
        .await
    }

    /// Grants the shard `credit` more for its responses: that of a message
    /// that HTTP/2 has taken ([`credit_of`]).
    ///
    /// It reaches the shard once half of what a stream starts with has been
    /// taken, so that a call with short responses sends nothing back for
    /// them, and the shard doesn't wait for a client that reads.
    pub fn grant(&self, credit: i64) {
        let mut half = self.half();
        half.taken += credit;
        if half.taken < RESPONSE_CREDIT / 2 {
            return;
        }
        let credit = mem::take(&mut half.taken);
        drop(half);
        self.pass(Passed::ResponseCredit(credit));
    }

    fn half(&self) -> RefMut<'_, CallerHalf> {
        RefMut::map(self.streams.halves(self.core), |halves| {
            &mut halves.callers[self.stream]
        })
    }

    fn pass(&self, passed: Passed) {
        self.streams.pass(self.core, self.stream, passed);
    }
}

impl Drop for CallerEnd {
    fn drop(&mut self) {
        let closed = self.half().closed;
        self.streams.halves(self.core).callers.remove(self.stream);
        if !closed {
            self.pass(Passed::ToShard(ToShard::Cancel));
        }
    }
}

/// The shard's end of a stream: a call that a router passed to it.
/// Dropped before [`close`](Self::close), it ends the call with `Internal`:
/// a shard that stops serving its calls answers them as the Go server does.
#[derive(Debug)]
pub struct ShardEnd {
    streams: Rc<Streams>,
    /// The core of the router.
    core: CoreId,
    stream: StreamId,
    head: Open,
}

impl ShardEnd {
    /// The head of the call.
    #[must_use]
    pub fn head(&self) -> &Open {
        &self.head
    }

    /// The next frame of the router: a request message, the end of the
    /// request, or the cancel of the call, which comes before what the stream
    /// still holds, and again after.
    pub async fn next(&self) -> ToShard {
        poll_fn(|cx| {
            let Some(mut half) = self.half() else {
                return Poll::Ready(ToShard::Cancel);
            };
            if let Some(frame) = half.frames.pop_front() {
                return Poll::Ready(frame);
            }
            register(&mut half.reader, cx);
            Poll::Pending
        })
        .await
    }

    /// Grants the router `credit` more request messages.
    pub fn grant(&self, credit: u32) {
        self.pass(Passed::RequestCredit(credit));
    }

    /// Sends a response message, once some of the router's credit is left,
    /// however little: the message takes all of its own.
    pub async fn send(&self, message: Bytes) -> Result<(), Cancelled> {
        let credit = credit_of(&message);
        poll_fn(|cx| {
            let Some(mut half) = self.half() else {
                return Poll::Ready(Err(Cancelled));
            };
            if half.credit <= 0 {
                register(&mut half.sender, cx);
                return Poll::Pending;
            }
            half.credit -= credit;
            Poll::Ready(Ok(()))
        })
        .await?;
        self.pass(Passed::ToCaller(ToCaller::Message(message)));
        Ok(())
    }

    /// Ends the call with `status`, after the response messages sent.
    pub fn close(self, status: Status) {
        self.end(|| status);
    }

    /// Ends the call, unless it has ended: the shard closed it, or the router
    /// cancelled it.
    fn end(&self, status: impl FnOnce() -> Status) {
        let half = self.streams.halves(self.core).shards.remove(self.stream);
        if half.is_some() {
            self.pass(Passed::ToCaller(ToCaller::Close(status())));
        }
    }

    /// The half of this end, until the router cancels the call.
    fn half(&self) -> Option<RefMut<'_, ShardHalf>> {
        let halves = self.streams.halves(self.core);
        RefMut::filter_map(halves, |halves| halves.shards.get_mut(self.stream)).ok()
    }

    fn pass(&self, passed: Passed) {
        self.streams.pass(self.core, self.stream, passed);
    }
}

impl Drop for ShardEnd {
    fn drop(&mut self) {
        let message = "the shard ended the call without a status";
        self.end(|| Status::new(Code::Internal, message));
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

/// Wakes the waker in `slot`, if any. The halves are borrowed meanwhile: a
/// wake only queues its task, which neither runs nor is dropped here.
fn wake(slot: &mut Option<Waker>) {
    if let Some(waker) = slot.take() {
        waker.wake();
    }
}

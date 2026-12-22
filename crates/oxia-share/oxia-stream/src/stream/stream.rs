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

use std::cell::{RefCell, RefMut};
use std::collections::VecDeque;
use std::fmt;
use std::rc::Rc;
use std::task::{Context, Waker};

use bytes::Bytes;
use http::HeaderMap;
use oxia_error::Status;
use oxia_rpc::grpc::PREFIX_LEN;
use oxia_rt::Instant;
use slotmap::{SecondaryMap, SlotMap, new_key_type};

use super::caller_end::CallerEnd;
use super::shard_end::ShardEnd;
use crate::inbox::Sender;
use crate::method::Method;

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
    pub(super) struct StreamId;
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
pub(super) enum Passed {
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
    pub(super) core: CoreId,
    /// The senders to the inboxes of all the cores, in order. A core sends
    /// nothing to its own.
    inboxes: Vec<Box<dyn Post>>,
    /// The halves, by the core of the other end.
    pub(super) halves: Vec<RefCell<Halves>>,
}

impl Streams {
    /// The streams of `core`, which has none yet, with the senders to the
    /// `inboxes` of all the cores, in order, which take a [`Letter`] as one of
    /// their own.
    #[must_use]
    pub fn new<L: From<Letter> + fmt::Debug + 'static>(
        core: CoreId,
        inboxes: Vec<Sender<L>>,
    ) -> Rc<Self> {
        let halves = inboxes.iter().map(|_| RefCell::default()).collect();
        let inboxes = inboxes
            .into_iter()
            .map(|inbox| Box::new(inbox) as Box<dyn Post>)
            .collect();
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
    pub(super) fn pass(&self, core: CoreId, stream: StreamId, passed: Passed) {
        if core == self.core {
            self.halves(core).take(stream, passed);
        } else {
            self.send(core, stream, Content::Passed(passed));
        }
    }

    fn send(&self, core: CoreId, stream: StreamId, content: Content) {
        self.inboxes[core.0].post(Letter {
            from: self.core,
            stream,
            content,
        });
    }

    pub(super) fn halves(&self, core: CoreId) -> RefMut<'_, Halves> {
        self.halves[core.0].borrow_mut()
    }
}

/// The halves, on a core, of its streams with another, or with itself.
#[derive(Debug, Default)]
pub(super) struct Halves {
    /// The halves of the routers, for calls to shards of the other core. The
    /// key of a half names its stream, and is never that of an earlier one,
    /// so what comes late for a stream that has ended finds no half.
    pub(super) callers: SlotMap<StreamId, CallerHalf>,
    /// The halves of the shards, for calls that the other core accepted,
    /// until the shard ends the call or the router cancels it.
    pub(super) shards: SecondaryMap<StreamId, ShardHalf>,
}

/// What a router reads of a stream.
#[derive(Debug, Default)]
pub(super) struct CallerHalf {
    pub(super) frames: VecDeque<ToCaller>,
    /// Whether the last frame has come, read or not: the status, or the call
    /// that came back. The shard has no end then.
    pub(super) closed: bool,
    /// The request messages that the router may still pass on.
    pub(super) credit: u32,
    /// The credit of the responses that HTTP/2 has taken, until the router
    /// grants it.
    pub(super) taken: i64,
    /// The waker of the router's task, which waits for a frame or for credit.
    pub(super) waker: Option<Waker>,
}

/// What a shard reads of a stream.
#[derive(Debug)]
pub(super) struct ShardHalf {
    pub(super) frames: VecDeque<ToShard>,
    /// The bytes of the responses that the shard may still send: below zero
    /// after a message that took more than was left.
    pub(super) credit: i64,
    /// The waker of the shard's task that waits for a frame.
    pub(super) reader: Option<Waker>,
    /// The waker of the shard's task that waits for credit to send.
    pub(super) sender: Option<Waker>,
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

/// Keeps the waker of `cx` in `slot`, unless it is there already.
pub(super) fn register(slot: &mut Option<Waker>, cx: &Context<'_>) {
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

/// The inbox of a core, which takes a letter of a stream as one of its own.
trait Post: fmt::Debug {
    fn post(&self, letter: Letter);
}

impl<L: From<Letter> + fmt::Debug> Post for Sender<L> {
    fn post(&self, letter: Letter) {
        self.send(L::from(letter));
    }
}

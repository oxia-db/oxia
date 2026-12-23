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

use std::cell::RefMut;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::Poll;

use bytes::Bytes;
use oxia_error::{Code, Status};

use super::stream::{
    Cancelled, CoreId, Open, Passed, ShardHalf, StreamId, Streams, ToCaller, ToShard, credit_of,
    register,
};

/// The shard's end of a stream: a call that a router passed to it.
/// Dropped before [`close`](Self::close), it ends the call with `Internal`:
/// a shard that stops serving its calls answers them as the Go server does.
#[derive(Debug)]
pub struct ShardEnd {
    pub(super) streams: Rc<Streams>,
    /// The core of the router.
    pub(super) core: CoreId,
    pub(super) stream: StreamId,
    pub(super) head: Open,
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

    /// Waits until the call is cancelled, and leaves the frames before that to
    /// [`next`](Self::next). The same task can wait for both.
    pub async fn cancelled(&self) {
        poll_fn(|cx| {
            let Some(mut half) = self.half() else {
                return Poll::Ready(());
            };
            register(&mut half.reader, cx);
            Poll::Pending
        })
        .await;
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

#[cfg(test)]
#[path = "../test/stream/shard_end.rs"]
mod tests;

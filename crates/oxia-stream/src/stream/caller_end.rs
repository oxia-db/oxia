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
use std::mem;
use std::rc::Rc;
use std::task::Poll;

use bytes::Bytes;

use super::stream::{
    CallerHalf, CoreId, Passed, RESPONSE_CREDIT, StreamId, Streams, ToCaller, ToShard, register,
};

/// The router's end of a stream: the call that it passed to the shard.
/// Dropped before the shard closes the stream, it cancels it.
#[derive(Debug)]
pub struct CallerEnd {
    pub(super) streams: Rc<Streams>,
    /// The core of the shard.
    pub(super) core: CoreId,
    pub(super) stream: StreamId,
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
    /// that HTTP/2 has taken ([`credit_of`](super::credit_of)).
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

#[cfg(test)]
#[path = "../../test/router/stream/caller_end.rs"]
mod tests;

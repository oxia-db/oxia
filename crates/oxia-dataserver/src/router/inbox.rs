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

//! The queue that the threads of a server send to one of them by
//! ([routing](../../../../../docs/rust/3-routing.md) §5): its inbox, with
//! many senders, and one task that takes the letters.
//!
//! The queue is tokio's unbounded channel, which needs none of tokio's
//! runtime. It has no lock, so a sender that the system stops in the middle
//! of a send holds no other back. It keeps the letters in blocks of 32, and
//! gives the blocks read back to the senders, so a short queue doesn't
//! allocate.
//!
//! Its senders share one tail, so a letter comes behind every one that was
//! sent before it: by the same thread, or by another whose own letter, to any
//! inbox, led to this one. The table of the shards counts on it
//! ([`table`](super::table)).

use std::future::poll_fn;
use std::sync::Arc;
use std::task::{Poll, ready};

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;

use super::stream::Letter;
use super::table::Update;
use crate::assignment::Assignments;

#[cfg(test)]
#[path = "../test/router/inbox.rs"]
mod tests;

/// What comes into the inbox of a core.
#[derive(Debug)]
pub enum ToCore {
    /// From another core: something of a stream between the two.
    Stream(Letter),
    /// From the control thread: what it tells the core of the table of the
    /// shards.
    Shards(Update),
    /// From the control thread: a new version of the assignments, which all
    /// the cores share.
    Assignments(Arc<Assignments>),
    /// From the control thread: a handshake has bound the server to an
    /// instance, which it does once.
    Bound {
        /// The id of the instance.
        instance_id: String,
        /// Tells the control thread that the core has it.
        done: oneshot::Sender<()>,
    },
}

/// The letters that an inbox hands over in a row, before it leaves its core
/// to the other tasks.
const BATCH: usize = 256;

/// An inbox, and a sender to it, which each thread that sends to it clones.
#[must_use]
pub fn inbox<L>() -> (Sender<L>, Inbox<L>) {
    let (sender, receiver) = unbounded_channel();
    (Sender(sender), Inbox(receiver))
}

/// Sends letters to an inbox.
#[derive(Debug)]
pub struct Sender<L>(UnboundedSender<L>);

impl<L> Sender<L> {
    /// Puts `letter` in the inbox, behind those that this sender put there
    /// before, and wakes the task of the inbox if it waits.
    ///
    /// The inbox never refuses one: those who send bound what it holds. Once
    /// the inbox is gone, with its thread, the letter is dropped.
    pub fn send(&self, letter: L) {
        let _ = self.0.send(letter);
    }
}

impl<L> Clone for Sender<L> {
    fn clone(&self) -> Self {
        Sender(self.0.clone())
    }
}

/// The inbox of a thread.
#[derive(Debug)]
pub struct Inbox<L>(UnboundedReceiver<L>);

impl<L> Inbox<L> {
    /// The next letter, behind those that came before it, or None once every
    /// sender is gone: for a task that waits while it handles one.
    pub async fn next(&mut self) -> Option<L> {
        self.0.recv().await
    }

    /// Hands each letter to `take`, those of one sender in their order, until
    /// every sender is gone.
    ///
    /// It is the one task of its thread that the letters wake, however many
    /// tasks `take` then wakes: a burst of letters costs one wake.
    pub async fn run(mut self, mut take: impl FnMut(L)) {
        let mut letters = Vec::with_capacity(BATCH);
        poll_fn(|cx| {
            let mut left = BATCH;
            while left > 0 {
                let received = ready!(self.0.poll_recv_many(cx, &mut letters, left));
                if received == 0 {
                    return Poll::Ready(());
                }
                letters.drain(..).for_each(&mut take);
                left -= received;
            }
            // More may wait: the other tasks go first
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
    }
}

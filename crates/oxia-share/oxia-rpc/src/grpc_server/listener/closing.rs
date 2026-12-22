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

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

/// The close of a server, which the task that serves it waits for.
///
/// The server owns it, and closes it. The task that serves it borrows it
/// through a [`Waiter`], which waits for the close, and which the server, once
/// closed, waits for until it is dropped. Both run on the server's core, one
/// at a time, and neither holds the borrow across an await: a `RefCell` is all
/// the guard it needs.
#[derive(Debug, Default)]
pub(super) struct Closing(RefCell<Waiters>);

/// The waiters of a close.
#[derive(Debug, Default)]
struct Waiters {
    /// Whether the server closed.
    closed: bool,
    /// The task of each waiter, by the waiter's id, once it has waited.
    tasks: BTreeMap<u64, Option<Waker>>,
    /// The id of the next waiter.
    next: u64,
    /// The task that closes the server, while waiters remain.
    closer: Option<Waker>,
}

impl Closing {
    /// A new waiter of the close of `closing`, which the close waits for until
    /// it is dropped.
    pub(super) fn waiter(closing: &Rc<Closing>) -> Waiter {
        let mut waiters = closing.0.borrow_mut();
        let id = waiters.next;
        waiters.next += 1;
        waiters.tasks.insert(id, None);
        Waiter {
            closing: Rc::clone(closing),
            id,
        }
    }

    /// Closes the server: wakes the waiters.
    pub(super) fn close(&self) {
        let mut waiters = self.0.borrow_mut();
        waiters.closed = true;
        for waker in waiters.tasks.values_mut().filter_map(Option::take) {
            waker.wake();
        }
    }

    /// Completes once no waiter remains.
    pub(super) async fn ended(&self) {
        poll_fn(|cx| {
            let mut waiters = self.0.borrow_mut();
            if waiters.tasks.is_empty() {
                return Poll::Ready(());
            }
            waiters.closer = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

/// A task that waits for the close of its server: the one that serves it.
/// Dropped, it tells the server that it ended.
#[derive(Debug)]
pub(super) struct Waiter {
    closing: Rc<Closing>,
    id: u64,
}

impl Waiter {
    /// Completes once the server closes.
    pub(super) async fn closed(&self) {
        poll_fn(|cx| self.poll_closed(cx)).await;
    }

    fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut waiters = self.closing.0.borrow_mut();
        if waiters.closed {
            return Poll::Ready(());
        }
        match waiters.tasks.entry(self.id).or_default() {
            Some(waker) => waker.clone_from(cx.waker()),
            task => *task = Some(cx.waker().clone()),
        }
        Poll::Pending
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        let mut waiters = self.closing.0.borrow_mut();
        waiters.tasks.remove(&self.id);
        if waiters.tasks.is_empty()
            && let Some(closer) = waiters.closer.take()
        {
            closer.wake();
        }
    }
}

#[cfg(test)]
#[path = "../../test/grpc_server/listener/closing.rs"]
mod tests;

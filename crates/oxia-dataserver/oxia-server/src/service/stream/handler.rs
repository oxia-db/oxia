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

//! How the handler of a call runs, and how its replies reach the call.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_core::Stream;
use oxia_error::Status;

#[cfg(test)]
#[path = "../../test/service/stream/handler.rs"]
mod tests;

/// The replies of the handler that `handler` starts, which runs as the call
/// reads them.
pub(crate) fn stream_replies<F>(handler: impl FnOnce(TaskReplies) -> F) -> ReplyStream
where
    F: Future<Output = Result<(), Status>> + 'static,
{
    let call = Rc::new(Call::default());
    call.start(handler(TaskReplies(Rc::clone(&call))));
    ReplyStream { call }
}

/// The replies of a handler that runs on the task of its call. There is room for
/// one: the handler goes on once the call has taken it. It costs a call no
/// channel. The handler is dropped with its call.
pub(crate) struct TaskReplies(Rc<Call>);

impl TaskReplies {
    /// Sends `message`, once there is room for it.
    pub(crate) async fn send(&self, message: impl Into<Bytes>) {
        // Nothing wakes a handler that waits here: its call polls it again for
        // the next reply, once it has taken the one before
        let has_room = |_: &mut Context<'_>| match *self.0.reply.borrow() {
            Some(_) => Poll::Pending,
            None => Poll::Ready(()),
        };
        poll_fn(has_room).await;
        self.0.reply.replace(Some(message.into()));
    }
}

/// A handler, until it ends.
type Running = Pin<Box<dyn Future<Output = Result<(), Status>>>>;

/// A call, whose stream owns it, and runs its handler.
///
/// Its handler has it too, and leaves its replies there. Nothing holds a borrow
/// of it across a wait.
#[derive(Default)]
struct Call {
    /// The handler, until it ends.
    running: RefCell<Option<Running>>,
    /// The next reply of the handler, until the stream takes it.
    reply: RefCell<Option<Bytes>>,
    /// The status that the handler ended with, if it isn't `Ok`, until the
    /// stream gives it.
    status: Cell<Option<Status>>,
}

impl Call {
    /// Has the stream run `handler`, from its next poll on.
    fn start(&self, handler: impl Future<Output = Result<(), Status>> + 'static) {
        self.running.replace(Some(Box::pin(handler)));
    }

    /// Goes on with the handler, until it has ended.
    fn poll(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut running = self.running.borrow_mut();
        let Some(handler) = &mut *running else {
            return Poll::Ready(());
        };
        if let Poll::Ready(status) = handler.as_mut().poll(cx) {
            *running = None;
            self.status.set(status.err());
            return Poll::Ready(());
        }
        Poll::Pending
    }
}

/// The replies of a handler, and then the status that it ends the call with,
/// if it isn't `Ok`.
pub(crate) struct ReplyStream {
    call: Rc<Call>,
}

impl fmt::Debug for ReplyStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplyStream")
            .field("running", &self.call.running.borrow().is_some())
            .finish_non_exhaustive()
    }
}

impl Drop for ReplyStream {
    /// The handler goes with the stream, though it has the call too.
    fn drop(&mut self) {
        drop(self.call.running.take());
    }
}

impl Stream for ReplyStream {
    type Item = Result<Bytes, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let ended = self.call.poll(cx);
        // Those that the handler sent before its status go first
        let reply = self.call.reply.take();
        if let Some(reply) = reply {
            return Poll::Ready(Some(Ok(reply)));
        }
        ended.map(|()| self.call.status.take().map(Err))
    }
}

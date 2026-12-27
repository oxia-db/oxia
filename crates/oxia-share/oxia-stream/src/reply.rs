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

use std::cell::RefCell;
use std::fmt;
use std::future::{pending, poll_fn};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_core::Stream;
use grpc_compio::codec::Streaming;
use oxia_async::Tasks;
use oxia_error::Status;
use tokio::sync::mpsc;

use crate::{Replies, Requests};

#[cfg(test)]
#[path = "test/reply.rs"]
mod tests;

/// The replies of a handler on a task of its own that wait for the call to
/// send them, for most calls. The transport has a queue too.
pub const REPLIES: usize = 16;

/// The replies of the handler that `handler` starts, which runs as the call
/// reads them.
pub fn stream_replies<F>(handler: impl FnOnce(TaskReplies) -> F) -> ReplyStream
where
    F: Future<Output = Result<(), Status>> + 'static,
{
    let reply = Rc::default();
    let handler = handler(TaskReplies(Rc::clone(&reply)));
    ReplyStream::new(handler, Replied::OnTask(reply))
}

/// The replies of a handler that runs on the task of its call, which takes them one at a time. It
/// costs a call no channel, unlike [`Replies`]. The handler is dropped with its call.
///
/// Nothing runs the handler while the transport waits for the client to take a reply: it waits then
/// in [`send`](Self::send), and nowhere else.
#[derive(Debug)]
pub struct TaskReplies(Rc<RefCell<Option<Bytes>>>);

impl TaskReplies {
    /// Sends `message`, and waits until the call has taken it, and wants the next one. A handler whose
    /// client stops lies still here, with nothing else under way.
    pub async fn send(&self, message: impl Into<Bytes>) {
        self.0.replace(Some(message.into()));
        // Nothing wakes it: its call polls it again for the next reply
        let is_taken = |_: &mut Context<'_>| match *self.0.borrow() {
            Some(_) => Poll::Pending,
            None => Poll::Ready(()),
        };
        poll_fn(is_taken).await;
    }
}

/// The replies of the handler that `handler` starts, on a task of its own, of the `tasks` of its
/// server, to the `requests` of the client, of which at most `ahead` wait for it. One that doesn't
/// decode ends the call at once, without those that still wait. At most `behind` replies wait for the
/// call, such as [`REPLIES`].
///
/// The handler can outlive its call, and has no context, which would cut it: it ends by itself, once
/// its client is gone at the latest.
pub fn stream_apart<T: 'static, F>(
    tasks: &Tasks,
    mut requests: Streaming<T>,
    ahead: usize,
    behind: usize,
    handler: impl FnOnce(Requests<T>, Replies) -> F,
) -> ReplyStream
where
    F: Future<Output = Result<(), Status>> + 'static,
{
    let (replies, received) = mpsc::channel(behind);
    let (passed, taken) = mpsc::channel(ahead);
    let mut answer = tasks.run(handler(Requests::new(taken), Replies::new(replies)));
    // The transport passes the requests on the task of the call only
    let mut pass = Box::pin(async move {
        while let Ok(room) = passed.reserve().await {
            let message = requests.message().await?;
            let ended = message.is_none();
            room.send(message);
            if ended {
                break;
            }
        }
        // `passed` stays: its end tells the handler that the client is gone
        let _passed = passed;
        pending::<Result<(), Status>>().await
    });
    let running = poll_fn(move |cx| {
        if let Poll::Ready(answer) = Pin::new(&mut answer).poll(cx) {
            let panicked = || Status::internal("the handler ended the call without a status");
            return Poll::Ready(answer.ok_or_else(panicked)?);
        }
        pass.as_mut().poll(cx)
    });
    ReplyStream::new(running, Replied::Apart(received))
}

/// A handler, until it ends.
type Running = Pin<Box<dyn Future<Output = Result<(), Status>>>>;

/// Where a handler leaves its replies for the call.
enum Replied {
    /// One that runs on the task of the call: the next one, until the stream takes it.
    OnTask(Rc<RefCell<Option<Bytes>>>),
    /// One on a task of its own.
    Apart(mpsc::Receiver<Bytes>),
}

/// The replies of a handler, and then the status that it ends the call with,
/// if it isn't `Ok`. It runs the handler, or what waits for it.
pub struct ReplyStream {
    /// Until it ends.
    running: Option<Running>,
    /// The status that it ended with, if it isn't `Ok`, until the stream gives
    /// it.
    status: Option<Status>,
    replied: Replied,
}

impl fmt::Debug for ReplyStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplyStream")
            .field("running", &self.running.is_some())
            .finish_non_exhaustive()
    }
}

impl ReplyStream {
    fn new(running: impl Future<Output = Result<(), Status>> + 'static, replied: Replied) -> Self {
        ReplyStream {
            running: Some(Box::pin(running)),
            status: None,
            replied,
        }
    }

    /// The one reply of a method that doesn't stream them, once its handler has
    /// ended.
    ///
    /// # Errors
    ///
    /// The status of the handler, and `Internal` if it replied nothing.
    pub async fn into_single(mut self) -> Result<Bytes, Status> {
        let mut single = None;
        while let Some(reply) = poll_fn(|cx| Pin::new(&mut self).poll_next(cx)).await {
            single = Some(reply?);
        }
        single.ok_or_else(|| Status::internal("the handler sent no response"))
    }
}

impl Stream for ReplyStream {
    type Item = Result<Bytes, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(running) = &mut self.running
            && let Poll::Ready(ended) = running.as_mut().poll(cx)
        {
            self.running = None;
            self.status = ended.err();
        }
        // Those that the handler sent before its status go first
        let reply = match &mut self.replied {
            Replied::OnTask(reply) => reply.take(),
            Replied::Apart(replies) => match replies.poll_recv(cx) {
                Poll::Ready(reply) => reply,
                Poll::Pending => None,
            },
        };
        if let Some(reply) = reply {
            return Poll::Ready(Some(Ok(reply)));
        }
        if self.running.is_some() {
            return Poll::Pending;
        }
        Poll::Ready(self.status.take().map(Err))
    }
}

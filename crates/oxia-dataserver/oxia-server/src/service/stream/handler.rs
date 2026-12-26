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
use std::future::{pending, poll_fn};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use futures_core::Stream;
use grpc_compio::codec::Streaming;
use grpc_compio::{Request, Response};
use oxia_error::{Code, Status};
use oxia_rt::Runtime;
use oxia_shard::ReadInProgress;
use oxia_shard::error::ShardError;
use oxia_shard::rpc::{Replies, Requests};
use tokio::sync::{mpsc, oneshot};

use super::ReplySink;

#[cfg(test)]
#[path = "../../test/service/stream/handler.rs"]
mod tests;

/// The replies of a handler on a task of its own that wait for the call to
/// send them. The transport has a queue too.
const REPLIES: usize = 16;

impl ReplySink for Replies {
    async fn send(&self, message: impl Into<Bytes>) -> Result<(), ShardError> {
        Replies::send(self, message).await
    }
}

/// Runs `change` on a task of its own, to its end, even once the client is
/// gone, and returns what it returns.
///
/// # Errors
///
/// Those of `change`.
pub(crate) async fn run_to_end<T: 'static>(
    runtime: &Runtime,
    change: impl Future<Output = Result<T, Status>> + 'static,
) -> Result<T, Status> {
    answer_of(run_apart(runtime, change).await)
}

/// The answer of `handler` to `request`, which changes a shard with `state`. The handler
/// runs to its end, as in [`run_to_end`].
///
/// # Errors
///
/// Those of `handler`.
pub(crate) async fn change<T: 'static, H>(
    runtime: &Runtime,
    state: &Rc<T>,
    request: Request<Bytes>,
    handler: H,
) -> Result<Response<Bytes>, Status>
where
    H: AsyncFnOnce(&T, &[u8]) -> Result<Bytes, Status> + 'static,
{
    let (state, message) = (Rc::clone(state), request.into_inner());
    let handled = async move { handler(&state, &message).await };
    run_to_end(runtime, handled).await.map(Response::new)
}

/// Runs `handler` on a task of its own, to its end, and gives its answer.
fn run_apart<T: 'static>(
    runtime: &Runtime,
    handler: impl Future<Output = Result<T, Status>> + 'static,
) -> oneshot::Receiver<Result<T, Status>> {
    let (reply, answer) = oneshot::channel();
    runtime
        .spawn(async move {
            // The client may be gone
            let _ = reply.send(handler.await);
        })
        .detach();
    answer
}

/// The answer of a handler, or `Internal` if it panicked, which ends the
/// run of its slot too.
fn answer_of<T>(answer: Result<Result<T, Status>, oneshot::error::RecvError>) -> Result<T, Status> {
    let message = "the shard ended the call without a status";
    answer.unwrap_or_else(|_| Err(Status::new(Code::Internal, message)))
}

/// The replies of the handler that `handler` starts, which runs as the call
/// reads them.
pub(crate) fn stream_replies<F>(handler: impl FnOnce(TaskReplies) -> F) -> ReplyStream
where
    F: Future<Output = Result<(), Status>> + 'static,
{
    let call = Rc::new(Call::default());
    call.start(handler(TaskReplies(Rc::clone(&call))));
    ReplyStream {
        call,
        channel: None,
    }
}

/// The replies of a handler that runs on the task of its call. There is room for
/// one: the handler goes on once the call has taken it. It costs a call no
/// channel, unlike [`Replies`]. The handler is dropped with its call.
pub(crate) struct TaskReplies(Rc<Call>);

impl TaskReplies {
    /// The call, for the shard that the handler reads to end, before it closes
    /// its database: nothing runs the handler while the client takes no reply.
    pub(crate) fn call(&self) -> Rc<dyn ReadInProgress> {
        Rc::<Call>::clone(&self.0)
    }
}

impl ReplySink for TaskReplies {
    async fn send(&self, message: impl Into<Bytes>) -> Result<(), ShardError> {
        // Nothing wakes a handler that waits here: its call polls it again for
        // the next reply, once it has taken the one before
        let has_room = |_: &mut Context<'_>| match *self.0.reply.borrow() {
            Some(_) => Poll::Pending,
            None => Poll::Ready(()),
        };
        poll_fn(has_room).await;
        self.0.reply.replace(Some(message.into()));
        Ok(())
    }
}

/// The replies of the handler that `handler` starts, on a task of its own, to
/// the `requests` of the client, of which at most `ahead` wait for it.
pub(crate) fn stream_apart<F>(
    runtime: &Runtime,
    mut requests: Streaming<Bytes>,
    ahead: usize,
    handler: impl FnOnce(Requests, Replies) -> F,
) -> ReplyStream
where
    F: Future<Output = Result<(), Status>> + 'static,
{
    let (replies, received) = mpsc::channel(REPLIES);
    let (passed, taken) = mpsc::channel(ahead);
    let mut answer = run_apart(
        runtime,
        handler(Requests::new(taken), Replies::new(replies)),
    );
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
            return Poll::Ready(answer_of(answer));
        }
        pass.as_mut().poll(cx)
    });
    let call = Rc::new(Call::default());
    call.start(running);
    ReplyStream {
        call,
        channel: Some(received),
    }
}

/// A handler, until it ends.
type Running = Pin<Box<dyn Future<Output = Result<(), Status>>>>;

/// A call, whose stream owns it, and runs its handler.
///
/// Two others have it: a handler on the task of the call, which leaves its
/// replies there, and the shard that this one reads, which can end it from
/// outside. Nothing holds a borrow of it across a wait.
#[derive(Default)]
struct Call {
    /// The handler, or what waits for it, until it ends.
    running: RefCell<Option<Running>>,
    /// The next reply of a handler on the task of the call, until the stream
    /// takes it.
    reply: RefCell<Option<Bytes>>,
    /// The status that the handler ended with, if it isn't `Ok`, until the
    /// stream gives it.
    status: Cell<Option<Status>>,
    /// The task of the call, once it waited for the handler.
    task: RefCell<Option<Waker>>,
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
        let mut task = self.task.borrow_mut();
        match &mut *task {
            Some(task) => task.clone_from(cx.waker()),
            None => *task = Some(cx.waker().clone()),
        }
        Poll::Pending
    }
}

impl ReadInProgress for Call {
    /// The handler goes, with all that it has, wherever it waits. The client
    /// gets a status that has it try again.
    fn end(&self) {
        tracing::debug!("Ending a call that reads a database that closes");
        drop(self.running.take());
        self.status.set(Some(ShardError::Closed.into()));
        if let Some(task) = self.task.take() {
            task.wake();
        }
    }
}

/// The replies of a handler, and then the status that it ends the call with,
/// if it isn't `Ok`.
pub(crate) struct ReplyStream {
    call: Rc<Call>,
    /// The replies of a handler on a task of its own. The others are in the
    /// call.
    channel: Option<mpsc::Receiver<Bytes>>,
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

impl ReplyStream {
    /// The one reply of a method that doesn't stream them, once its handler has
    /// ended.
    ///
    /// # Errors
    ///
    /// The status of the handler, and `Internal` if it replied nothing.
    pub(crate) async fn into_single(mut self) -> Result<Bytes, Status> {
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
        let ended = self.call.poll(cx);
        // Those that the handler sent before its status go first
        let reply = match &mut self.channel {
            Some(replies) => match replies.poll_recv(cx) {
                Poll::Ready(reply) => reply,
                Poll::Pending => None,
            },
            None => self.call.reply.take(),
        };
        if let Some(reply) = reply {
            return Poll::Ready(Some(Ok(reply)));
        }
        ended.map(|()| self.call.status.take().map(Err))
    }
}

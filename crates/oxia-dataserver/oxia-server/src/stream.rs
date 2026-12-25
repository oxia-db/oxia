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

//! How the handler of a call runs, and what it streams.
//!
//! A handler that only reads runs on the task of its call
//! ([`stream_replies`]), and is dropped as the client goes away. One that
//! changes the shard runs on a task of its own, to its end, so that the change
//! doesn't stop halfway: its answer comes back to the call ([`run_to_end`]),
//! or, for a stream, two channels join it to the call ([`stream_apart`]).

use std::cell::RefCell;
use std::convert::Infallible;
use std::fmt;
use std::future::{pending, poll_fn};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_core::Stream;
use grpc_compio::codec::Streaming;
use grpc_compio::{Request, Response};
use oxia_dsdp::error::Cancelled;
use oxia_dsdp::stream::{Replies, Requests};
use oxia_error::{Code, Status};
use oxia_rt::Runtime;
use tokio::sync::{mpsc, oneshot};

#[cfg(test)]
#[path = "test/stream.rs"]
mod tests;

/// The replies of a handler on a task of its own that wait for the call to
/// send them. The transport has a queue too.
const REPLIES: usize = 16;

/// Where a handler sends its replies: [`TaskReplies`] on the task of its call,
/// or [`Replies`] on a task of its own.
pub(crate) trait ReplySink {
    /// Sends `message`, once there is room for it.
    ///
    /// # Errors
    ///
    /// [`Cancelled`] once the client is gone.
    fn send(&self, message: impl Into<Bytes>) -> impl Future<Output = Result<(), Cancelled>>;
}

impl ReplySink for Replies {
    async fn send(&self, message: impl Into<Bytes>) -> Result<(), Cancelled> {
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
    run_to_end_with(runtime, |_| change).await
}

/// As [`run_to_end`], for a change that wants to know when the client is gone:
/// the future that it gets completes then.
///
/// # Errors
///
/// Those of `change`.
pub(crate) async fn run_to_end_with<T, F>(
    runtime: &Runtime,
    change: impl FnOnce(ClientGone) -> F,
) -> Result<T, Status>
where
    T: 'static,
    F: Future<Output = Result<T, Status>> + 'static,
{
    let (_waiting, gone) = oneshot::channel();
    answer_of(run_apart(runtime, change(ClientGone(gone))).await)
}

/// The answer of `handler` to `request`, which changes one of `shards`. The handler
/// runs to its end, as in [`run_to_end`].
///
/// # Errors
///
/// Those of `handler`.
pub(crate) async fn change<T: 'static, H>(
    runtime: &Runtime,
    shards: &Rc<T>,
    request: Request<Bytes>,
    handler: H,
) -> Result<Response<Bytes>, Status>
where
    H: AsyncFnOnce(&T, &[u8]) -> Result<Bytes, Status> + 'static,
{
    let (shards, message) = (Rc::clone(shards), request.into_inner());
    let handled = async move { handler(&shards, &message).await };
    run_to_end(runtime, handled).await.map(Response::new)
}

/// Completes once the client of a call is gone.
#[derive(Debug)]
pub(crate) struct ClientGone(oneshot::Receiver<Infallible>);

impl Future for ClientGone {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        Pin::new(&mut self.0).poll(cx).map(drop)
    }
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
/// run of its core too.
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
    let place = TaskReplies::default();
    let received = Received::Task(place.clone());
    ReplyStream::new(received, handler(place))
}

/// The replies of a handler that runs on the task of its call. There is room for
/// one: the handler goes on once the call has taken it. It costs a call no
/// channel, unlike [`Replies`]. The handler is dropped with its call.
#[derive(Debug, Clone, Default)]
pub(crate) struct TaskReplies(Rc<RefCell<Option<Bytes>>>);

impl ReplySink for TaskReplies {
    async fn send(&self, message: impl Into<Bytes>) -> Result<(), Cancelled> {
        // Nothing wakes a handler that waits here: its call polls it again for
        // the next reply, once it has taken the one before
        let has_room = |_: &mut Context<'_>| match *self.0.borrow() {
            Some(_) => Poll::Pending,
            None => Poll::Ready(()),
        };
        poll_fn(has_room).await;
        *self.0.borrow_mut() = Some(message.into());
        Ok(())
    }
}

/// Where a [`ReplyStream`] takes the replies from.
enum Received {
    Channel(mpsc::Receiver<Bytes>),
    Task(TaskReplies),
}

impl Received {
    fn poll(&mut self, cx: &mut Context<'_>) -> Option<Bytes> {
        match self {
            Received::Channel(replies) => match replies.poll_recv(cx) {
                Poll::Ready(reply) => reply,
                Poll::Pending => None,
            },
            Received::Task(replies) => replies.0.borrow_mut().take(),
        }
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
    ReplyStream::new(Received::Channel(received), running)
}

/// A handler, until it ends.
type Running = Pin<Box<dyn Future<Output = Result<(), Status>>>>;

/// The replies of a handler, and then the status that it ends the call with,
/// if it isn't `Ok`.
pub(crate) struct ReplyStream {
    replies: Received,
    /// The handler, or what waits for it, until it ends.
    running: Option<Running>,
    status: Result<(), Status>,
}

impl fmt::Debug for ReplyStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplyStream")
            .field("running", &self.running.is_some())
            .finish_non_exhaustive()
    }
}

impl ReplyStream {
    fn new(replies: Received, running: impl Future<Output = Result<(), Status>> + 'static) -> Self {
        ReplyStream {
            replies,
            running: Some(Box::pin(running)),
            status: Ok(()),
        }
    }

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
        if let Some(running) = &mut self.running
            && let Poll::Ready(status) = running.as_mut().poll(cx)
        {
            self.running = None;
            self.status = status;
        }
        // Those that the handler sent before its status go first
        if let Some(reply) = self.replies.poll(cx) {
            return Poll::Ready(Some(Ok(reply)));
        }
        if self.running.is_some() {
            return Poll::Pending;
        }
        let status = std::mem::replace(&mut self.status, Ok(()));
        Poll::Ready(status.err().map(Err))
    }
}

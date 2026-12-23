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
use oxia_error::{Code, Status};
use oxia_rt::Runtime;
use tokio::sync::{mpsc, oneshot};

#[cfg(test)]
#[path = "test/stream.rs"]
mod tests;

/// The replies of a handler on a task of its own that wait for the call to
/// send them. The transport has a queue too.
const REPLIES: usize = 16;

/// The call was cancelled: the client is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cancelled;

impl From<Cancelled> for Status {
    fn from(_: Cancelled) -> Self {
        Status::new(Code::Cancelled, "context canceled")
    }
}

/// The messages that a handler streams to its client. Their stream ends once
/// the handler has returned.
#[derive(Debug, Clone)]
pub struct Replies(mpsc::Sender<Bytes>);

impl Replies {
    /// Sends `message`, once there is room for it.
    ///
    /// # Errors
    ///
    /// [`Cancelled`] once the client is gone.
    pub async fn send(&self, message: impl Into<Bytes>) -> Result<(), Cancelled> {
        self.0.send(message.into()).await.map_err(|_| Cancelled)
    }

    /// Waits until the client is gone.
    pub async fn client_gone(&self) {
        self.0.closed().await;
    }
}

/// Where a handler sends its replies: to [`Replies`], or, until the router goes,
/// straight to the stream of the router, with no channel between.
pub trait ReplySink {
    /// Sends `message`, once there is room for it.
    ///
    /// # Errors
    ///
    /// [`Cancelled`] once the client is gone.
    fn send(&self, message: impl Into<Bytes>) -> impl Future<Output = Result<(), Cancelled>>;

    /// Waits until the client is gone.
    fn client_gone(&self) -> impl Future<Output = ()>;
}

impl ReplySink for Replies {
    async fn send(&self, message: impl Into<Bytes>) -> Result<(), Cancelled> {
        Replies::send(self, message).await
    }

    async fn client_gone(&self) {
        Replies::client_gone(self).await;
    }
}

/// Where a handler takes the messages of its client from: [`Requests`], or the
/// stream of the router, as [`ReplySink`].
pub trait RequestSource {
    /// The next message, or None once the client has sent them all.
    ///
    /// # Errors
    ///
    /// [`Cancelled`] once the client is gone.
    fn next(&mut self) -> impl Future<Output = Result<Option<Bytes>, Cancelled>>;
}

impl RequestSource for Requests {
    async fn next(&mut self) -> Result<Option<Bytes>, Cancelled> {
        Requests::next(self).await
    }
}

/// The messages that a client streams to a handler on a task of its own.
#[derive(Debug)]
pub struct Requests(mpsc::Receiver<Option<Bytes>>);

impl Requests {
    /// The next message, or None once the client has sent them all. After
    /// that, it waits until the client is gone.
    ///
    /// # Errors
    ///
    /// [`Cancelled`] once the client is gone.
    pub async fn next(&mut self) -> Result<Option<Bytes>, Cancelled> {
        self.0.recv().await.ok_or(Cancelled)
    }
}

/// Runs `change` on a task of its own, to its end, even once the client is
/// gone, and returns what it returns.
///
/// # Errors
///
/// Those of `change`.
pub async fn run_to_end<T: 'static>(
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
pub async fn run_to_end_with<T, F>(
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

/// Completes once the client of a call is gone.
#[derive(Debug)]
pub struct ClientGone(oneshot::Receiver<Infallible>);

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
pub fn stream_replies<F>(handler: impl FnOnce(TaskReplies) -> F) -> ReplyStream
where
    F: Future<Output = Result<(), Status>> + 'static,
{
    let place = TaskReplies::default();
    let received = Received::Task(place.clone());
    ReplyStream::new(received, handler(place))
}

/// The replies of a handler that runs on the task of its call. There is room for
/// one: the handler goes on once the call has taken it. It costs a call no
/// channel, unlike [`Replies`].
#[derive(Debug, Clone, Default)]
pub struct TaskReplies(Rc<RefCell<Option<Bytes>>>);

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

    async fn client_gone(&self) {
        // The handler is dropped with its call
        pending().await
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
pub fn stream_apart<F>(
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
    let mut answer = run_apart(runtime, handler(Requests(taken), Replies(replies)));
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
pub struct ReplyStream {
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

/// The client of a call that comes to its handler without a gRPC server: from
/// the router, or from a test. Dropped, the client is gone.
#[derive(Debug)]
pub struct LocalClient {
    requests: mpsc::Sender<Option<Bytes>>,
    replies: std::cell::RefCell<mpsc::Receiver<Bytes>>,
}

impl LocalClient {
    /// Opens a call, in which `ahead` requests wait for the handler, and as
    /// many replies for the client.
    #[must_use]
    pub fn open(ahead: usize) -> (LocalClient, Requests, Replies) {
        let (requests, taken) = mpsc::channel(ahead);
        let (replies, received) = mpsc::channel(ahead);
        let client = LocalClient {
            requests,
            replies: received.into(),
        };
        (client, Requests(taken), Replies(replies))
    }

    /// Sends `message`, once there is room for it. The handler may have ended.
    pub async fn send(&self, message: impl Into<Bytes>) {
        let _ = self.requests.send(Some(message.into())).await;
    }

    /// Ends the requests, once there is room for it.
    pub async fn finish(&self) {
        let _ = self.requests.send(None).await;
    }

    /// The next reply, or None once the handler has returned.
    pub async fn next(&self) -> Option<Bytes> {
        poll_fn(|cx| self.replies.borrow_mut().poll_recv(cx)).await
    }
}

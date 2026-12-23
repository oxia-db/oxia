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

use std::convert::Infallible;
use std::fmt;
use std::future::{pending, poll_fn};
use std::pin::Pin;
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

/// The answer of a handler, or `Internal` if it panicked, which stops the slot.
fn answer_of<T>(
    answer: Result<Result<T, Status>, oneshot::error::RecvError>,
) -> Result<T, Status> {
    let message = "the shard ended the call without a status";
    answer.unwrap_or_else(|_| Err(Status::new(Code::Internal, message)))
}

/// The replies of the handler that `handler` starts, which runs as the call
/// reads them.
pub fn stream_replies<F>(handler: impl FnOnce(Replies) -> F) -> ReplyStream
where
    F: Future<Output = Result<(), Status>> + 'static,
{
    // One: the handler goes on once the call has taken the reply
    let (replies, received) = mpsc::channel(1);
    ReplyStream::new(received, handler(Replies(replies)))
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
    ReplyStream::new(received, running)
}

/// The replies of a handler, and then the status that it ends the call with,
/// if it isn't `Ok`.
pub struct ReplyStream {
    replies: mpsc::Receiver<Bytes>,
    /// The handler, or what waits for it, until it ends.
    running: Option<Pin<Box<dyn Future<Output = Result<(), Status>>>>>,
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
    fn new(
        replies: mpsc::Receiver<Bytes>,
        running: impl Future<Output = Result<(), Status>> + 'static,
    ) -> Self {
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
    pub async fn into_single(mut self) -> Result<Bytes, grpc_compio::Status> {
        let mut single = None;
        while let Some(reply) = poll_fn(|cx| Pin::new(&mut self).poll_next(cx)).await {
            single = Some(reply?);
        }
        single.ok_or_else(|| grpc_compio::Status::internal("the handler sent no response"))
    }
}

impl Stream for ReplyStream {
    type Item = Result<Bytes, grpc_compio::Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(running) = &mut self.running
            && let Poll::Ready(status) = running.as_mut().poll(cx)
        {
            self.running = None;
            self.status = status;
        }
        // Those that the handler sent before its status go first
        if let Poll::Ready(Some(reply)) = self.replies.poll_recv(cx) {
            return Poll::Ready(Some(Ok(reply)));
        }
        if self.running.is_some() {
            return Poll::Pending;
        }
        let status = std::mem::replace(&mut self.status, Ok(()));
        Poll::Ready(status.err().map(|status| Err(status.into())))
    }
}

/// The ends of a call that a test holds, as its client: the messages of its
/// requests, None for their end, and the replies.
#[cfg(any(test, feature = "test-util"))]
pub type ClientEnds = (mpsc::Sender<Option<Bytes>>, mpsc::Receiver<Bytes>);

/// The ends of a call of a test, which `ahead` requests wait in, and as many
/// replies.
#[cfg(any(test, feature = "test-util"))]
#[must_use]
pub fn open_local(ahead: usize) -> (ClientEnds, Requests, Replies) {
    let (passed, taken) = mpsc::channel(ahead);
    let (replies, received) = mpsc::channel(ahead);
    ((passed, received), Requests(taken), Replies(replies))
}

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
//!
//! A read sends what it finds in [`Batches`].

use std::cell::RefCell;
use std::convert::Infallible;
use std::fmt;
use std::future::{pending, poll_fn};
use std::mem;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use buffa::encoding::varint_len;
use buffa::types::put_len_delimited_header;
use buffa::{Message, SizeCache};
use bytes::Bytes;
use futures_core::Stream;
use grpc_compio::codec::Streaming;
use grpc_compio::{Request, Response};
use oxia_error::{Code, Status};
use oxia_rt::Runtime;
use oxia_shard::error::ShardError;
use oxia_shard::stream::{Replies, Requests};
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
    /// [`ShardError::Cancelled`] once the client is gone.
    fn send(&self, message: impl Into<Bytes>) -> impl Future<Output = Result<(), ShardError>>;
}

impl ReplySink for Replies {
    async fn send(&self, message: impl Into<Bytes>) -> Result<(), ShardError> {
        Replies::send(self, message).await
    }
}

/// The replies of a read: messages of type `M`, each with the results that come until it is
/// full. The results are the field 1 of the message, which they are encoded into as they
/// come: building the message first would take a copy of each of them (D39).
#[derive(Debug)]
pub(crate) struct Batches<'a, S, M> {
    replies: &'a S,
    /// What each message has beside its results.
    rest: M,
    /// How many bytes of results fill a message, or how many results.
    max_bytes: usize,
    max_results: usize,
    /// The encoding of the results of the next message, how many there are, and of how many
    /// bytes.
    message: Vec<u8>,
    results: usize,
    bytes: usize,
    /// The length of the last message sent, if any.
    last_len: Option<usize>,
}

impl<'a, S: ReplySink, M: Message> Batches<'a, S, M> {
    /// The batches sent to `replies`, each with `rest` beside its results, which `max_bytes`
    /// of them fill.
    pub(crate) fn new(replies: &'a S, rest: M, max_bytes: usize) -> Self {
        Batches {
            replies,
            rest,
            max_bytes,
            max_results: usize::MAX,
            message: Vec::new(),
            results: 0,
            bytes: 0,
            last_len: None,
        }
    }

    /// The same, which `max_results` results fill too.
    pub(crate) fn max_results(self, max_results: usize) -> Self {
        Batches {
            max_results,
            ..self
        }
    }

    /// Adds `result`, which counts for `bytes`.
    ///
    /// # Errors
    ///
    /// [`ShardError::Cancelled`] once the client is gone.
    pub(crate) async fn push(
        &mut self,
        result: &impl Message,
        bytes: usize,
    ) -> Result<(), ShardError> {
        let mut sizes = SizeCache::new();
        let len = result.compute_size(&mut sizes);
        self.push_header(len as usize);
        result.write_to(&mut sizes, &mut self.message);
        self.count(bytes).await
    }

    /// Adds `result`, as [`push`](Self::push) does, for the messages whose results are bytes.
    pub(crate) async fn push_bytes(
        &mut self,
        result: &[u8],
        bytes: usize,
    ) -> Result<(), ShardError> {
        self.push_header(result.len());
        self.message.extend_from_slice(result);
        self.count(bytes).await
    }

    /// Sends the results that are left. Without any result at all, it sends what the messages
    /// have beside them, if anything.
    ///
    /// # Errors
    ///
    /// [`ShardError::Cancelled`] once the client is gone.
    pub(crate) async fn finish(mut self) -> Result<(), ShardError> {
        let said = self.last_len.is_some() || self.rest.encoded_len() == 0;
        if self.message.is_empty() && said {
            return Ok(());
        }
        self.send().await
    }

    /// Appends the header of a result, with room for the `len` bytes that come after it.
    ///
    /// A message leaves with its buffer. The first result of the next one takes another, with
    /// the length of the last message and an eighth more: enough for a message that is a
    /// little longer.
    fn push_header(&mut self, len: usize) {
        let room = match self.last_len {
            Some(last_len) if self.message.is_empty() => last_len + last_len / 8,
            _ => 0,
        };
        let size = 1 + varint_len(len as u64) + len;
        self.message.reserve(size.max(room));
        put_len_delimited_header(1, len as u64, &mut self.message);
    }

    async fn count(&mut self, bytes: usize) -> Result<(), ShardError> {
        self.results += 1;
        self.bytes += bytes;
        if self.results < self.max_results && self.bytes < self.max_bytes {
            return Ok(());
        }
        self.send().await
    }

    async fn send(&mut self) -> Result<(), ShardError> {
        self.rest.encode(&mut self.message);
        self.last_len = Some(self.message.len());
        (self.results, self.bytes) = (0, 0);
        self.replies.send(mem::take(&mut self.message)).await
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
    async fn send(&self, message: impl Into<Bytes>) -> Result<(), ShardError> {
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
        let status = mem::replace(&mut self.status, Ok(()));
        Poll::Ready(status.err().map(Err))
    }
}

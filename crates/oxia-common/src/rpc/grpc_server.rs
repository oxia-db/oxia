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

//! The server side of gRPC over HTTP/2: the calls of a connection, each run by
//! a task of its own, on h2 used directly (D44).
//!
//! The Go server leaves this to grpc-go 1.85, and this module does what grpc-go
//! does where a client can tell. It checks the head of a request in grpc-go's
//! order, and refuses it with the same HTTP status and code (D46). It answers
//! with the same headers: `:status` and `content-type` before the first
//! message, then `grpc-status` and `grpc-message` in the trailers, or all four
//! in one block when no message went out. A read or a send of a message that
//! fails ends the call at once with its status, whatever the service returns
//! after, and a deadline that passes resets the call with `CANCEL`.
//!
//! The frames of a request are read as they arrive, so that h2 doesn't keep
//! them (D44), but their window goes back to the client only as the service
//! takes their messages: a service that doesn't read holds its client back
//! after a window. The window of the message that the service waits for goes
//! back as it arrives, so a message longer than the window still arrives whole.
//!
//! h2's windows, and its limit on the streams of a connection, are its
//! defaults for now: 65,535 bytes for a stream and as much for the connection,
//! so a call that holds its window holds back the other calls of its
//! connection (routing §8 and §13).

use std::borrow::Cow;
use std::cell::RefCell;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use std::{mem, str};

use bytes::{Buf, Bytes};
use h2::server::SendResponse;
use h2::{Reason, RecvStream, SendStream};
use http::header::{CONTENT_TYPE, HOST};
use http::uri::PathAndQuery;
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode, request};
use oxia_runtime::{Instant, Runtime};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::constant::MAX_GRPC_FRAME_SIZE;
use crate::rpc::grpc::{
    Chunk, Code, GRPC_MESSAGE, GRPC_STATUS, GRPC_STATUS_DETAILS_BIN, MessageDeframer, Status,
    encode_details, encode_message,
};
use crate::rpc::grpcmetrics::{self, MethodMetrics, RpcType};

mod head;
mod listener;
mod on_grpc_compio;
#[cfg(test)]
mod tests;

pub(crate) use listener::Backoff;
pub use listener::{GrpcServer, Listener, StartError, bind};
pub use on_grpc_compio::{Name, Named};

/// The calls that a server serves.
pub trait Service: 'static {
    /// Serves `call`, and returns the status that it ends with.
    ///
    /// The future runs on the task of the call, which drops it if the call
    /// ends first: when the client resets the call or goes away, when its
    /// deadline passes, or when a read or a send of a message fails.
    fn call<'a>(&'a self, call: Call<'a>) -> impl Future<Output = Status> + 'a;

    /// How the messages of `method`, `/<service>/<method>`, stream, for the
    /// metrics of its calls, which go-grpc-prometheus counts: None, by default,
    /// for a method that the service doesn't have, whose calls aren't counted, as
    /// grpc-go's interceptors don't see them.
    fn rpc_type(&self, method: &str) -> Option<RpcType> {
        let _ = method;
        None
    }

    /// The router of `service`, which serves this one's calls, for a server of
    /// grpc-compio: under the names of this one's gRPC services, Oxia's by
    /// default, as grpc-compio routes a call by the name of its service. A call
    /// to a service that it doesn't name ends with `Unimplemented`.
    fn grpc_compio_router<T: Service>(
        service: &Rc<T>,
        server: grpc_compio::transport::Server,
    ) -> grpc_compio::transport::Router
    where
        Self: Sized,
    {
        on_grpc_compio::oxia_services(service, server)
    }
}

/// A call: the head of its request, and the messages that it reads and sends.
#[derive(Debug)]
pub struct Call<'a> {
    head: request::Parts,
    peer: Option<SocketAddr>,
    deadline: Option<Instant>,
    /// The messages of the request.
    pub requests: Requests<'a>,
    /// The messages of the response.
    pub responses: Responses<'a>,
}

impl Call<'_> {
    /// The method that the call names, as grpc-go takes it: the path of the
    /// request as it came, a query included, `/<service>/<method>` from a
    /// client of gRPC's.
    pub fn method(&self) -> &str {
        self.head
            .uri
            .path_and_query()
            .map_or("", PathAndQuery::as_str)
    }

    /// The headers of the request: the metadata of the call, and gRPC's own.
    pub fn metadata(&self) -> &HeaderMap {
        &self.head.headers
    }

    /// Takes the headers of the request, to hand them on without a copy:
    /// [`metadata`](Self::metadata) has none after, and
    /// [`authority`](Self::authority) no longer finds a `host`.
    pub fn take_metadata(&mut self) -> HeaderMap {
        mem::take(&mut self.head.headers)
    }

    /// The authority that the client sent the request to, as grpc-go reads
    /// it: the `:authority`, else the `host`. None when it isn't UTF-8.
    pub fn authority(&self) -> Option<&str> {
        match self.head.uri.authority() {
            Some(authority) => Some(authority.as_str()),
            None => str::from_utf8(self.head.headers.get(HOST)?.as_bytes()).ok(),
        }
    }

    /// The address of the client, when the connection is one of TCP.
    pub fn peer(&self) -> Option<SocketAddr> {
        self.peer
    }

    /// When the deadline of the call passes, if its client set one.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }
}

/// The messages of the request of a call.
#[derive(Debug)]
pub struct Requests<'a> {
    inner: RequestsInner<'a>,
}

#[derive(Debug)]
enum RequestsInner<'a> {
    H2(&'a RefCell<CallState>),
    Compio(grpc_compio::server::Requests),
}

impl Requests<'_> {
    /// The next message of the request, or None once the client has sent them
    /// all.
    ///
    /// An error ends the call with its status at once, as in grpc-go: a
    /// message longer than the limit, a compressed one, or one that the end of
    /// the request cuts short.
    pub async fn next(&mut self) -> Result<Option<Bytes>, Status> {
        let call = match &mut self.inner {
            RequestsInner::H2(call) => *call,
            RequestsInner::Compio(requests) => {
                return requests.next().await.map_err(Status::from_compio);
            }
        };
        let next = poll_fn(|cx| call.borrow_mut().poll_next(cx)).await;
        if let (Ok(Some(_)), Some(metrics)) = (&next, &call.borrow().metrics) {
            metrics.received();
        }
        next
    }

    /// The message of a request to a method that isn't client streaming. As
    /// grpc-go, it waits for the end of the request, and ends the call with
    /// `Internal` when the request has no message or more than one.
    pub async fn single(&mut self) -> Result<Bytes, Status> {
        if let RequestsInner::Compio(requests) = &mut self.inner {
            return requests.single().await.map_err(Status::from_compio);
        }
        let Some(message) = self.next().await? else {
            return Err(self.fail("no request message, where the method takes one"));
        };
        match self.next().await? {
            None => Ok(message),
            Some(_) => Err(self.fail("more than one request message, where the method takes one")),
        }
    }

    fn fail(&self, message: &str) -> Status {
        let status = Status::new(Code::Internal, message);
        match &self.inner {
            RequestsInner::H2(call) => call.borrow_mut().fail(status),
            RequestsInner::Compio(_) => status,
        }
    }
}

/// The messages of the response of a call.
#[derive(Debug)]
pub struct Responses<'a> {
    inner: ResponsesInner<'a>,
}

#[derive(Debug)]
enum ResponsesInner<'a> {
    H2(&'a RefCell<CallState>),
    Compio(grpc_compio::server::Responses),
}

impl Responses<'_> {
    /// Sends `message`, once h2 has room for it, after the headers of the
    /// response for the first one. Dropped before it completes, it may still
    /// send the message.
    ///
    /// An error ends the call with its status at once, as in grpc-go: a
    /// message longer than [`MAX_SEND_MESSAGE_LEN`](crate::rpc::grpc::MAX_SEND_MESSAGE_LEN).
    pub async fn send(&mut self, message: Bytes) -> Result<(), Status> {
        let call = match &mut self.inner {
            ResponsesInner::H2(call) => *call,
            ResponsesInner::Compio(responses) => {
                return responses.send(message).await.map_err(Status::from_compio);
            }
        };
        let chunk = Chunk::new(message).map_err(|status| call.borrow_mut().fail(status))?;
        let mut chunk = Some(chunk);
        poll_fn(|cx| call.borrow_mut().poll_send(cx, &mut chunk)).await;
        if let Some(metrics) = &call.borrow().metrics {
            metrics.sent();
        }
        Ok(())
    }
}

/// How long a client has to start HTTP/2 on a new connection, before the
/// server closes it: grpc-go's `connectionTimeout`.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);

/// Serves the calls that come on the connection `io`, each by a task of its
/// own on `runtime`, until the client closes the connection, or `shutdown`
/// completes and the calls open then end.
///
/// When `shutdown` completes, the client is told to open no more calls, with
/// a GOAWAY, as grpc-go's `GracefulStop` does. A client that hasn't sent
/// HTTP/2's preface within 120 s fails the connection, as in grpc-go, whose
/// limit covers the client's first frame too.
pub async fn serve_connection<S, I>(
    runtime: Runtime,
    io: I,
    service: Rc<S>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), ConnectionError>
where
    S: Service,
    I: AsyncRead + AsyncWrite + Unpin,
{
    serve_connection_from(runtime, io, None, service, shutdown).await
}

/// As [`serve_connection`], for a connection from `peer`, which the calls tell.
async fn serve_connection_from<S, I>(
    runtime: Runtime,
    io: I,
    peer: Option<SocketAddr>,
    service: Rc<S>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), ConnectionError>
where
    S: Service,
    I: AsyncRead + AsyncWrite + Unpin,
{
    let mut shutdown = pin!(shutdown);
    let mut handshake = pin!(h2::server::Builder::new().handshake::<_, Chunk>(io));
    // The expiry ends with the handshake, so that its timer doesn't outlive it
    let handshaken = {
        let mut expiry = pin!(runtime.sleep(HANDSHAKE_TIMEOUT));
        poll_fn(|cx| {
            if shutdown.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            if let Poll::Ready(handshaken) = handshake.as_mut().poll(cx) {
                return Poll::Ready(Some(handshaken.map_err(ConnectionError::Http2)));
            }
            expiry
                .as_mut()
                .poll(cx)
                .map(|()| Some(Err(ConnectionError::HandshakeTimeout)))
        })
        .await
    };
    let Some(handshaken) = handshaken else {
        return Ok(());
    };
    let mut connection = handshaken?;
    let mut draining = false;
    loop {
        let accepted = poll_fn(|cx| {
            if !draining && shutdown.as_mut().poll(cx).is_ready() {
                connection.graceful_shutdown();
                draining = true;
            }
            connection.poll_accept(cx)
        });
        match accepted.await {
            Some(Ok((request, respond))) => {
                serve_request(&runtime, peer, &service, request, respond)
            }
            Some(Err(error)) => return Err(ConnectionError::Http2(error)),
            None => return Ok(()),
        }
    }
}

/// Why a connection failed: other than by its client closing it, or by a
/// shutdown.
#[derive(Debug, thiserror::Error)]
pub enum ConnectionError {
    /// The client didn't send HTTP/2's preface within 120 s.
    #[error("no HTTP/2 preface within {:?}", HANDSHAKE_TIMEOUT)]
    HandshakeTimeout,
    /// An error of HTTP/2's, or of the connection's IO, as h2 reports it.
    #[error("{0}")]
    Http2(#[source] h2::Error),
}

/// Starts the call of `request` on a task of its own, or refuses it.
fn serve_request<S: Service>(
    runtime: &Runtime,
    peer: Option<SocketAddr>,
    service: &Rc<S>,
    request: Request<RecvStream>,
    mut respond: SendResponse<Chunk>,
) {
    let (head, body) = request.into_parts();
    match head::check(&head) {
        Ok(start) => {
            let call = run_call(
                runtime.clone(),
                service.clone(),
                head,
                peer,
                start,
                body,
                respond,
            );
            runtime.spawn(call).detach();
        }
        Err(refusal) => {
            let answer = answer(refusal.http_status, refusal.content_type, &refusal.status);
            // Fails only when the client has reset the call already, and
            // then nothing goes out
            let _ = respond.send_response(answer, true);
        }
    }
}

/// How a call ends.
#[derive(Debug)]
enum Outcome {
    /// With a status: the service's, or that of a read or a send that failed.
    Done(Status),
    /// Its deadline passed: it is reset with `CANCEL`, as grpc-go does.
    Expired,
    /// The client reset it, or the connection broke: nothing more goes out.
    Gone,
}

/// Runs a call that the head of its request has started, until it ends.
async fn run_call<S: Service>(
    runtime: Runtime,
    service: Rc<S>,
    head: request::Parts,
    peer: Option<SocketAddr>,
    start: head::Start,
    body: RecvStream,
    respond: SendResponse<Chunk>,
) {
    let deadline = start.timeout.map(|timeout| runtime.now() + timeout);
    let method = head.uri.path_and_query().map_or("", PathAndQuery::as_str);
    let metrics = service
        .rpc_type(method)
        .map(|rpc_type| grpcmetrics::method_metrics(false, rpc_type, method));
    if let Some(metrics) = &metrics {
        metrics.started();
    }
    let state = RefCell::new(CallState {
        body,
        body_ended: false,
        deframer: MessageDeframer::new(MAX_GRPC_FRAME_SIZE),
        held: 0,
        reader: None,
        respond: Some(respond),
        sending: None,
        content_type: start.content_type,
        outgoing: None,
        sender: None,
        failed: None,
        metrics,
    });
    let outcome = {
        let call = Call {
            head,
            peer,
            deadline,
            requests: Requests {
                inner: RequestsInner::H2(&state),
            },
            responses: Responses {
                inner: ResponsesInner::H2(&state),
            },
        };
        let mut handler = pin!(service.call(call));
        let mut expiry = pin!(deadline.map(|deadline| runtime.sleep_until(deadline)));
        poll_fn(|cx| poll_call(cx, &state, expiry.as_mut().as_pin_mut(), handler.as_mut())).await
    };
    state.into_inner().finish(outcome);
}

/// Polls a call: the frames of its request, its reset, its deadline, and its
/// handler, whose messages it hands to h2.
fn poll_call(
    cx: &mut Context<'_>,
    state: &RefCell<CallState>,
    mut expiry: Option<Pin<&mut impl Future<Output = ()>>>,
    mut handler: Pin<&mut impl Future<Output = Status>>,
) -> Poll<Outcome> {
    loop {
        {
            let mut call = state.borrow_mut();
            if call.poll_body(cx).is_ready() || call.poll_reset(cx).is_ready() {
                return Poll::Ready(Outcome::Gone);
            }
        }
        if let Some(expiry) = &mut expiry
            && expiry.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(Outcome::Expired);
        }
        let handled = handler.as_mut().poll(cx);
        let mut call = state.borrow_mut();
        if let Poll::Ready(status) = handled {
            return Poll::Ready(Outcome::Done(call.failed.take().unwrap_or(status)));
        }
        if let Some(status) = call.failed.take() {
            return Poll::Ready(Outcome::Done(status));
        }
        if call.poll_outgoing(cx).is_pending() {
            return Poll::Pending;
        }
    }
}

/// The state of a call, which its task and the handles of its handler share.
///
/// The task owns it: it creates it, reads the frames of the request into it,
/// hands the messages of the response to h2, and ends it. The handles,
/// `Requests` and `Responses`, borrow it from the handler's future, which the
/// task polls, and never across an await. Only the task polls h2's handles,
/// so that h2 wakes the task, whichever futures of the handler wait.
#[derive(Debug)]
struct CallState {
    /// The frames of the request.
    body: RecvStream,
    /// Whether the client has sent the last frame of the request.
    body_ended: bool,
    deframer: MessageDeframer,
    /// The bytes read from `body` whose window h2 holds still.
    held: usize,
    /// The waker of the handler's `next`, which the next frames wake.
    reader: Option<Waker>,
    /// Sends the headers of the response, until they go out.
    respond: Option<SendResponse<Chunk>>,
    /// The body of the response, once its headers went out.
    sending: Option<SendStream<Chunk>>,
    /// The content type of the response.
    content_type: HeaderValue,
    /// The message that the handler sends, until the task hands it to h2.
    outgoing: Option<Chunk>,
    /// The waker of the handler's `send`, which wakes when its message goes.
    sender: Option<Waker>,
    /// The status of the first read or send that failed, which ends the call.
    failed: Option<Status>,
    /// The counters of the method, when the service has it.
    metrics: Option<Rc<MethodMetrics>>,
}

impl CallState {
    /// Reads the frames of the request that have arrived. Ready when the
    /// client has gone: it reset the call, or the connection broke.
    fn poll_body(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let mut arrived = false;
        while !self.body_ended {
            match self.body.poll_data(cx) {
                Poll::Ready(Some(Ok(data))) => {
                    self.held += data.len();
                    self.deframer.push(data);
                }
                Poll::Ready(Some(Err(_))) => return Poll::Ready(()),
                Poll::Ready(None) => self.body_ended = true,
                Poll::Pending => break,
            }
            arrived = true;
        }
        if arrived {
            wake(&mut self.reader, cx);
        }
        Poll::Pending
    }

    /// Ready when the client has reset the call, or the connection broke.
    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let reset = match &mut self.sending {
            Some(sending) => sending.poll_reset(cx),
            None => self
                .respond
                .as_mut()
                .expect("unsent headers")
                .poll_reset(cx),
        };
        reset.map(drop)
    }

    /// Hands the message that the handler sends to h2, once h2 has room for
    /// it, after the headers of the response. Ready then, or when the room
    /// grows, for the task to poll the handler again.
    fn poll_outgoing(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(chunk) = self.outgoing.take() else {
            return Poll::Pending;
        };
        let sending = self.sending.get_or_insert_with(|| {
            let head = response_head(&self.content_type);
            let mut respond = self.respond.take().expect("unsent headers");
            respond
                .send_response(head, false)
                .expect("checked: the call is open")
        });
        sending.reserve_capacity(chunk.remaining());
        if sending.capacity() == 0 {
            self.outgoing = Some(chunk);
            return sending.poll_capacity(cx).map(drop);
        }
        // A message fits in one send of h2's with its prefix, which
        // MAX_SEND_MESSAGE_LEN bounds, and room means an open call
        sending
            .send_data(chunk, false)
            .expect("checked: the call is open, and the message fits");
        wake(&mut self.sender, cx);
        Poll::Ready(())
    }

    /// The next message of the request, for the handler's `next`.
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Bytes>, Status>> {
        let next = match self.deframer.take_message() {
            Ok(None) if !self.body_ended => {
                self.release(true);
                self.reader = Some(cx.waker().clone());
                return Poll::Pending;
            }
            Ok(None) if self.deframer.buffered() > 0 => {
                let message = "the request ends in the middle of a message";
                Err(self.fail(Status::new(Code::Internal, message)))
            }
            Ok(message) => {
                self.release(false);
                Ok(message)
            }
            Err(status) => Err(self.fail(status)),
        };
        Poll::Ready(next)
    }

    /// Queues the message of the handler's `send` for the task to hand to
    /// h2, once the one before has gone. Ready once it has gone too.
    fn poll_send(&mut self, cx: &mut Context<'_>, chunk: &mut Option<Chunk>) -> Poll<()> {
        if self.outgoing.is_none() {
            match chunk.take() {
                Some(chunk) => self.outgoing = Some(chunk),
                None => return Poll::Ready(()),
            }
        }
        self.sender = Some(cx.waker().clone());
        Poll::Pending
    }

    /// Keeps `status` as the one that ends the call, unless a read or a send
    /// failed before, and returns it.
    fn fail(&mut self, status: Status) -> Status {
        self.failed.get_or_insert_with(|| status.clone());
        status
    }

    /// Gives h2 back the window of the bytes that the handler has taken, and,
    /// while it `waits`, of those of the message that it waits for. The
    /// frames that arrive wake a handler that waits, whose `next` then
    /// releases them.
    fn release(&mut self, waits: bool) {
        let buffered = self.deframer.buffered();
        let keep = match (waits, self.deframer.next_len()) {
            (false, _) => buffered,
            (true, Some(len)) => buffered.saturating_sub(len),
            (true, None) => 0,
        };
        if self.held > keep {
            self.body
                .flow_control()
                .release_capacity(self.held - keep)
                .expect("checked: at most the bytes read");
            self.held = keep;
        }
    }

    /// Ends the call with `outcome`, which is the last that it sends.
    fn finish(self, outcome: Outcome) {
        if let Some(metrics) = &self.metrics {
            metrics.handled_with(match &outcome {
                Outcome::Done(status) => status.code(),
                Outcome::Expired => Code::DeadlineExceeded,
                Outcome::Gone => Code::Canceled,
            });
        }
        match (outcome, self.sending) {
            (Outcome::Done(status), Some(mut sending)) => sending
                .send_trailers(trailers(&status))
                .expect("checked: the call is open"),
            (Outcome::Done(status), None) => {
                let answer = answer(StatusCode::OK, self.content_type, &status);
                let mut respond = self.respond.expect("unsent headers");
                respond
                    .send_response(answer, true)
                    .expect("checked: the call is open");
            }
            (Outcome::Expired, Some(mut sending)) => sending.send_reset(Reason::CANCEL),
            (Outcome::Expired, None) => {
                let mut respond = self.respond.expect("unsent headers");
                respond.send_reset(Reason::CANCEL);
            }
            (Outcome::Gone, _) => {}
        }
    }
}

/// The head of a response that has messages: `:status` 200, and the content
/// type.
fn response_head(content_type: &HeaderValue) -> Response<()> {
    let mut head = Response::new(());
    head.headers_mut()
        .insert(CONTENT_TYPE, content_type.clone());
    head
}

/// A response that ends a call with `status` before any message, in one block
/// of headers: Trailers-Only, in gRPC's terms.
fn answer(http_status: StatusCode, content_type: HeaderValue, status: &Status) -> Response<()> {
    let mut answer = Response::new(());
    *answer.status_mut() = http_status;
    answer.headers_mut().insert(CONTENT_TYPE, content_type);
    insert_status(answer.headers_mut(), status);
    answer
}

/// The trailers that end a call with `status`, after its messages.
fn trailers(status: &Status) -> HeaderMap {
    let mut trailers = HeaderMap::with_capacity(2);
    insert_status(&mut trailers, status);
    trailers
}

/// Inserts the headers that carry `status`, as grpc-go writes them: its code,
/// its message, even an empty one, and its details if it has any.
fn insert_status(headers: &mut HeaderMap, status: &Status) {
    const CODES: [&str; 17] = [
        "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16",
    ];
    let code = HeaderValue::from_static(CODES[status.code() as usize]);
    headers.insert(GRPC_STATUS, code);
    let message = match encode_message(status.message()) {
        Cow::Borrowed(message) => HeaderValue::from_str(message),
        Cow::Owned(message) => HeaderValue::from_maybe_shared(Bytes::from(message)),
    };
    let message = message.expect("checked: encode_message writes printable ASCII");
    headers.insert(GRPC_MESSAGE, message);
    if let Some(details) = encode_details(status) {
        let details = HeaderValue::from_maybe_shared(Bytes::from(details))
            .expect("checked: base64 is printable ASCII");
        headers.insert(GRPC_STATUS_DETAILS_BIN, details);
    }
}

/// Wakes the waker in `slot`, unless it is that of `cx`, the task of the
/// call, which polls the handler next anyway.
fn wake(slot: &mut Option<Waker>, cx: &Context<'_>) {
    if let Some(waker) = slot.take()
        && !waker.will_wake(cx.waker())
    {
        waker.wake();
    }
}

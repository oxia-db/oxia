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

//! The streams of the calls of a [`Connection`](super::Connection), as
//! grpc-go's `ClientStream` and `GenericClientStream`.

use std::cell::RefCell;
use std::fmt;
use std::marker::PhantomData;
use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;

use crate::rpc::grpc::{Code, Status};
use crate::rpc::grpcmetrics::MethodMetrics;

/// A stream of a call, as grpc-go's `ClientStream`: the messages of its
/// request, which [`send_msg`](Self::send_msg) sends, and those of its
/// response, which [`recv_msg`](Self::recv_msg) takes, with the status that
/// it ends with.
///
/// One task may send while another receives, through an `Rc`. The deadline
/// of the call fails both with `DeadlineExceeded`. Dropped before its call has
/// ended, it resets the call with `CANCEL`, as the cancel of grpc-go's context
/// does.
pub struct ClientStream {
    stream: grpc_compio::client::ClientStream,
    /// Resets the call when Oxia fails it: on a message that doesn't decode.
    /// A call that it reset already stays as it is.
    cancel: grpc_compio::CancellationHandle,
    /// The status that Oxia failed the call with, which every later send and
    /// receive returns, as grpc-go's `finish`.
    failed: RefCell<Option<Status>>,
    /// The counters of the method, but for a unary call, which
    /// [`Connection::invoke`] counts.
    metrics: Option<Rc<MethodMetrics>>,
}

impl fmt::Debug for ClientStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientStream")
            .field("deadline", &self.stream.deadline())
            .finish_non_exhaustive()
    }
}

impl ClientStream {
    /// The stream of the call that grpc-compio opened, which `cancel` resets,
    /// counted in `metrics`, unless the call is unary.
    pub(super) fn new(
        stream: grpc_compio::client::ClientStream,
        cancel: grpc_compio::CancellationHandle,
        metrics: Option<Rc<MethodMetrics>>,
    ) -> Self {
        ClientStream {
            stream,
            cancel,
            failed: RefCell::default(),
            metrics,
        }
    }

    /// Sends `message`, once there is room for it, as grpc-go's `SendMsg`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, once it has ended, which may be
    /// `Ok` when the server ended it first, where grpc-go returns `io.EOF`;
    /// `Internal` after [`close_send`](Self::close_send); and
    /// `ResourceExhausted` for a message over
    /// [`MAX_SEND_MESSAGE_LEN`](crate::rpc::grpc::MAX_SEND_MESSAGE_LEN).
    pub async fn send_msg(&self, message: Bytes) -> Result<(), Status> {
        self.failed()?;
        let sent = self.stream.send_message(message).await;
        sent.map_err(Status::from_compio)?;
        if let Some(metrics) = &self.metrics {
            metrics.sent();
        }
        Ok(())
    }

    /// Ends the request, as grpc-go's `CloseSend`. It does nothing once the
    /// request or the call has ended.
    pub fn close_send(&self) {
        self.stream.close_send();
    }

    /// The next message of the response, or None once the call has ended
    /// with `Ok`, as grpc-go's `RecvMsg`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, when it isn't `Ok`: the server's,
    /// or that of a failure, such as `Unavailable` for a connection that
    /// broke.
    pub async fn recv_msg(&self) -> Result<Option<Bytes>, Status> {
        self.failed()?;
        let received = self.stream.message().await;
        let received = received.map_err(Status::from_compio);
        if let Some(metrics) = &self.metrics {
            match &received {
                Ok(Some(_)) => metrics.received(),
                Ok(None) => metrics.handled_with(Code::Ok),
                Err(status) => metrics.handled_with(status.code()),
            }
        }
        received
    }

    fn failed(&self) -> Result<(), Status> {
        self.failed.borrow().clone().map_or(Ok(()), Err)
    }

    /// Ends the call with `status`, unless it ended before, and returns the
    /// status it ends with: it resets the call with `CANCEL`, as grpc-go's
    /// `finish`.
    fn fail(&self, status: Status) -> Status {
        let failed = self.failed.borrow_mut().get_or_insert(status).clone();
        // A clone: cancelling takes the handle
        self.cancel.clone().cancel();
        failed
    }

    /// The single message of the response, after which the call ends with
    /// `Ok`, as grpc-go's unary calls and `CloseAndRecv` take it.
    pub(super) async fn recv_single(&self) -> Result<Bytes, Status> {
        let Some(message) = self.recv_msg().await? else {
            let message = "cardinality violation: received no response message from \
                           non-server-streaming RPC";
            return Err(Status::new(Code::Internal, message));
        };
        match self.recv_msg().await? {
            None => Ok(message),
            Some(_) => {
                let message = "cardinality violation: expected <EOF> for non \
                               server-streaming RPCs, but received another message";
                Err(Status::new(Code::Internal, message))
            }
        }
    }
}

/// A stream of typed messages, as grpc-go's `GenericClientStream`: each
/// request message is encoded before it goes, and each response message
/// decoded once it has arrived.
pub struct GenericClientStream<Req, Res> {
    stream: ClientStream,
    messages: PhantomData<fn(&Req) -> Res>,
}

impl<Req, Res> fmt::Debug for GenericClientStream<Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.stream.fmt(f)
    }
}

impl<Req: Message, Res: Message> GenericClientStream<Req, Res> {
    /// The typed messages of `stream`.
    #[must_use]
    pub fn new(stream: ClientStream) -> Self {
        GenericClientStream {
            stream,
            messages: PhantomData,
        }
    }

    /// Sends `request`, as grpc-go's `Send`.
    ///
    /// # Errors
    ///
    /// As [`ClientStream::send_msg`].
    pub async fn send(&self, request: &Req) -> Result<(), Status> {
        self.stream.send_msg(request.encode_to_bytes()).await
    }

    /// The next message of the response, or None once the call has ended with
    /// `Ok`, as grpc-go's `Recv`.
    ///
    /// # Errors
    ///
    /// As [`ClientStream::recv_msg`], and `Internal` for a message that
    /// doesn't decode, which ends the call.
    pub async fn recv(&self) -> Result<Option<Res>, Status> {
        match self.stream.recv_msg().await? {
            Some(message) => self.decode(&message).map(Some),
            None => Ok(None),
        }
    }

    /// Ends the request, as grpc-go's `CloseSend`.
    pub fn close_send(&self) {
        self.stream.close_send();
    }

    /// Ends the request, and returns the single message of the response, as
    /// grpc-go's `CloseAndRecv`.
    ///
    /// # Errors
    ///
    /// As [`recv`](Self::recv), and `Internal` when the server answers with no
    /// message or more than one.
    pub async fn close_and_recv(&self) -> Result<Res, Status> {
        self.stream.close_send();
        let message = self.stream.recv_single().await?;
        self.decode(&message)
    }

    fn decode(&self, message: &[u8]) -> Result<Res, Status> {
        decode(message).map_err(|status| self.stream.fail(status))
    }
}

/// The message in `bytes`, or `Internal`, as grpc-go fails a message that
/// doesn't decode.
pub(super) fn decode<M: Message>(bytes: &[u8]) -> Result<M, Status> {
    M::decode_from_slice(bytes).map_err(|error| {
        let message = format!("grpc: failed to unmarshal the received message: {error}");
        Status::new(Code::Internal, message)
    })
}

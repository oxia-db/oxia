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

use std::net::SocketAddr;
use std::time::Duration;
use std::{mem, str};

use bytes::Bytes;
use http::header::HOST;
use http::uri::PathAndQuery;
use http::{HeaderMap, request};
use oxia_runtime::Instant;

use crate::rpc::grpc::Status;
use crate::rpc::grpcmetrics::RpcType;

/// The calls that a server serves.
pub trait Service: 'static {
    /// Serves `call`, and returns the status that it ends with.
    ///
    /// The future runs on the task of the call, which drops it if the call
    /// ends first: when the client resets the call or goes away, when its
    /// deadline passes, or when a read or a send of a message fails.
    fn call(&self, call: Call) -> impl Future<Output = Status> + '_;

    /// How the messages of `method`, `/<service>/<method>`, stream, for the
    /// metrics of its calls, which go-grpc-prometheus counts: None, by default,
    /// for a method that the service doesn't have, whose calls aren't counted, as
    /// grpc-go's interceptors don't see them.
    fn rpc_type(&self, method: &str) -> Option<RpcType> {
        let _ = method;
        None
    }
}

/// A call: the head of its request, and the messages that it reads and sends.
#[derive(Debug)]
pub struct Call {
    pub(super) head: request::Parts,
    pub(super) peer: Option<SocketAddr>,
    pub(super) deadline: Option<Instant>,
    /// The messages of the request.
    pub requests: Requests,
    /// The messages of the response.
    pub responses: Responses,
}

impl Call {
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
pub struct Requests {
    pub(super) inner: grpc_compio::server::Requests,
}

impl Requests {
    /// The next message of the request, or None once the client has sent them
    /// all.
    ///
    /// An error ends the call with its status at once, as in grpc-go: a
    /// message longer than the limit, a compressed one, or one that the end of
    /// the request cuts short.
    pub async fn next(&mut self) -> Result<Option<Bytes>, Status> {
        self.inner.message().await.map_err(Status::from_compio)
    }

    /// The message of a request to a method that isn't client streaming. As
    /// grpc-go, it waits for the end of the request, and ends the call with
    /// `Internal` when the request has no message or more than one.
    pub async fn single(&mut self) -> Result<Bytes, Status> {
        self.inner.single().await.map_err(Status::from_compio)
    }
}

/// The messages of the response of a call.
#[derive(Debug)]
pub struct Responses {
    pub(super) inner: grpc_compio::server::Responses,
}

impl Responses {
    /// Sends `message`, once there is room for it, after the headers of the
    /// response for the first one. Dropped before it completes, it may still
    /// send the message.
    ///
    /// An error ends the call with its status at once, as in grpc-go: a
    /// message longer than [`MAX_SEND_MESSAGE_LEN`](crate::rpc::grpc::MAX_SEND_MESSAGE_LEN).
    pub async fn send(&mut self, message: Bytes) -> Result<(), Status> {
        self.inner
            .send_message(message)
            .await
            .map_err(Status::from_compio)
    }
}

/// How long a client has to start HTTP/2 on a new connection, before the
/// server closes it: grpc-go's `connectionTimeout`.
pub(super) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);

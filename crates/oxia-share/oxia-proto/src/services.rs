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

//! The services that the data server serves, generated at build time by
//! grpc-compio's generator: a trait to implement for each, and the server that
//! passes it the calls. And the clients of the methods that Oxia calls itself, whose messages are
//! owned ([`MessageCodec`]).
//!
//! The handlers get their requests decoded ([`RequestCodec`]), most of them as a
//! [`RequestView`], but for those of the streams of the replication, which the
//! shard decodes ([`BytesCodec`]). They encode their responses themselves.

use std::marker::PhantomData;

use buffa::view::OwnedView;
use buffa::{DecodeError, HasMessageView, Message, MessageView};
use bytes::{Buf, BufMut, Bytes};
use grpc_compio::codec::{
    BufferSettings, Codec, DecodeBuf, Decoder, EncodeBuf, Encoder, Streaming,
};
use grpc_compio::service::CallType;
use grpc_compio::{Request, Response, Status};

use crate::io::oxia::proto::v1::{
    CloseSessionRequest, CreateDataServerRequest, CreateNamespaceRequest, CreateSessionRequest,
    DeleteDataServerRequest, DeleteNamespaceRequest, DrainedDataServerRequest,
    GetDataServerRequest, GetNamespaceRequest, GetSequenceUpdatesRequest, ListDataServersRequest,
    ListNamespacesRequest, ListRequest, NotificationsRequest, PatchDataServerRequest,
    PatchNamespaceRequest, RangeScanRequest, ReadRequest, SessionHeartbeat, ShardAssignments,
    ShardAssignmentsRequest, SplitShardRequest, WriteRequest,
};

#[allow(missing_docs, clippy::all, clippy::pedantic)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/services.rs"));
}

/// The methods of the services, by their path, and how each streams.
pub use self::generated::METHODS;
pub use self::generated::{admin, compat, health, replication, v1};

/// How the method at `path` streams, if a service has it.
#[must_use]
pub fn find_call_type(path: &str) -> Option<CallType> {
    let mut methods = METHODS.iter();
    methods
        .find(|(method, _)| *method == path)
        .map(|&(_, call_type)| call_type)
}

/// The codec of the messages as they are on the wire.
#[derive(Debug, Clone, Copy, Default)]
pub struct BytesCodec;

impl Codec for BytesCodec {
    type Encode = Bytes;
    type Decode = Bytes;
    type Encoder = BytesCodec;
    type Decoder = BytesCodec;

    fn encoder(&mut self) -> BytesCodec {
        BytesCodec
    }

    fn decoder(&mut self) -> BytesCodec {
        BytesCodec
    }
}

impl Encoder for BytesCodec {
    type Item = Bytes;
    type Error = Status;

    fn encode(&mut self, message: Bytes, buf: &mut EncodeBuf<'_>) -> Result<(), Status> {
        buf.put(message);
        Ok(())
    }

    /// No buffer: an empty one takes the message's own, without a copy.
    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::new(0, 0)
    }
}

impl Decoder for BytesCodec {
    type Item = Bytes;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
        Ok(Some(buf.copy_to_bytes(buf.remaining())))
    }
}

/// A request `M` as a view, with the buffer that it borrows from: decoding it
/// copies none of its bytes.
pub type RequestView<M> = OwnedView<<M as HasMessageView>::View<'static>>;

/// A request that the [`RequestCodec`] decodes.
pub trait FromWire: Sized + 'static {
    /// Decodes `message`, the bytes of the wire.
    ///
    /// # Errors
    ///
    /// Why they aren't the message.
    fn from_wire(message: Bytes) -> Result<Self, DecodeError>;
}

impl<V: MessageView<'static> + 'static> FromWire for OwnedView<V> {
    fn from_wire(message: Bytes) -> Result<Self, DecodeError> {
        OwnedView::decode(message)
    }
}

impl FromWire for WriteRequest {
    fn from_wire(message: Bytes) -> Result<Self, DecodeError> {
        WriteRequest::decode_from_slice(&message)
    }
}

impl FromWire for ShardAssignments {
    fn from_wire(message: Bytes) -> Result<Self, DecodeError> {
        ShardAssignments::decode_from_slice(&message)
    }
}

/// The requests of the admin service.
macro_rules! owned_from_wire {
    ($($request:ty),* $(,)?) => {
        $(
            impl FromWire for $request {
                fn from_wire(message: Bytes) -> Result<Self, DecodeError> {
                    <$request>::decode_from_slice(&message)
                }
            }
        )*
    };
}

owned_from_wire! {
    CreateDataServerRequest, CreateNamespaceRequest, DeleteDataServerRequest, DeleteNamespaceRequest,
    DrainedDataServerRequest, GetDataServerRequest, GetNamespaceRequest, ListDataServersRequest,
    ListNamespacesRequest, PatchDataServerRequest, PatchNamespaceRequest, SplitShardRequest,
}

/// The codec of a method whose requests are decoded as `T`, and whose responses
/// are encoded already. A request that doesn't decode ends its call with
/// `Internal`, as grpc-go's does.
#[derive(Debug)]
pub struct RequestCodec<T>(PhantomData<fn() -> T>);

impl<T> Default for RequestCodec<T> {
    fn default() -> Self {
        RequestCodec(PhantomData)
    }
}

impl<T: FromWire> Codec for RequestCodec<T> {
    type Encode = Bytes;
    type Decode = T;
    type Encoder = BytesCodec;
    type Decoder = RequestCodec<T>;

    fn encoder(&mut self) -> BytesCodec {
        BytesCodec
    }

    fn decoder(&mut self) -> RequestCodec<T> {
        RequestCodec::default()
    }
}

impl<T: FromWire> Decoder for RequestCodec<T> {
    type Item = T;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<T>, Status> {
        let request = T::from_wire(buf.copy_to_bytes(buf.remaining()));
        request.map(Some).map_err(|error| {
            Status::internal(format!("error decoding the request message: {error}"))
        })
    }
}

/// The codec of a client, whose requests are `Req`, and its responses `Res`.
#[derive(Debug)]
pub struct MessageCodec<Req, Res>(PhantomData<fn(Req) -> Res>);

impl<Req, Res> Default for MessageCodec<Req, Res> {
    fn default() -> Self {
        MessageCodec(PhantomData)
    }
}

impl<Req: Message + 'static, Res: Message + 'static> Codec for MessageCodec<Req, Res> {
    type Encode = Req;
    type Decode = Res;
    type Encoder = MessageCodec<Req, Res>;
    type Decoder = MessageCodec<Req, Res>;

    fn encoder(&mut self) -> MessageCodec<Req, Res> {
        MessageCodec::default()
    }

    fn decoder(&mut self) -> MessageCodec<Req, Res> {
        MessageCodec::default()
    }
}

impl<Req: Message, Res> Encoder for MessageCodec<Req, Res> {
    type Item = Req;
    type Error = Status;

    fn encode(&mut self, request: Req, buf: &mut EncodeBuf<'_>) -> Result<(), Status> {
        buf.put(request.encode_to_bytes());
        Ok(())
    }
}

impl<Req, Res: Message> Decoder for MessageCodec<Req, Res> {
    type Item = Res;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<Res>, Status> {
        decode_response(&buf.copy_to_bytes(buf.remaining())).map(Some)
    }
}

/// The response in `bytes`.
///
/// # Errors
///
/// `Internal`, as grpc-go fails a response that doesn't decode.
pub fn decode_response<M: Message>(bytes: &[u8]) -> Result<M, Status> {
    M::decode_from_slice(bytes).map_err(|error| {
        Status::internal(format!(
            "grpc: failed to unmarshal the received message: {error}"
        ))
    })
}

/// The clients that know `OxiaClient` by its former name get the same service.
macro_rules! forward {
    ($($stream:ident $method:ident($request:ty);)* ; $($unary:ident($message:ty);)*) => {
        impl<T: v1::oxia_client_server::OxiaClient> compat::oxia_client_server::OxiaClient for T {
            $(
                type $stream = <T as v1::oxia_client_server::OxiaClient>::$stream;

                async fn $method(
                    &self,
                    request: Request<$request>,
                ) -> Result<Response<Self::$stream>, Status> {
                    v1::oxia_client_server::OxiaClient::$method(self, request).await
                }
            )*
            $(
                async fn $unary(
                    &self,
                    request: Request<$message>,
                ) -> Result<Response<Bytes>, Status> {
                    v1::oxia_client_server::OxiaClient::$unary(self, request).await
                }
            )*
        }
    };
}

forward! {
    GetShardAssignmentsStream get_shard_assignments(RequestView<ShardAssignmentsRequest>);
    WriteStreamStream write_stream(Streaming<WriteRequest>);
    ReadStream read(RequestView<ReadRequest>);
    ListStream list(RequestView<ListRequest>);
    RangeScanStream range_scan(RequestView<RangeScanRequest>);
    GetSequenceUpdatesStream get_sequence_updates(RequestView<GetSequenceUpdatesRequest>);
    GetNotificationsStream get_notifications(RequestView<NotificationsRequest>);
    ;
    write(WriteRequest);
    create_session(RequestView<CreateSessionRequest>);
    keep_alive(RequestView<SessionHeartbeat>);
    close_session(RequestView<CloseSessionRequest>);
}

#[cfg(test)]
#[path = "test/services.rs"]
mod tests;

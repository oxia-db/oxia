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
//! passes it the calls.
//!
//! The messages are the bytes of the wire ([`BytesCodec`]): a handler decodes
//! the views that it needs, and encodes its responses itself.

use bytes::{Buf, BufMut, Bytes};
use grpc_compio::codec::{
    BufferSettings, Codec, DecodeBuf, Decoder, EncodeBuf, Encoder, Streaming,
};
use grpc_compio::service::CallType;
use grpc_compio::{Request, Response, Status};

#[allow(missing_docs, clippy::all, clippy::pedantic)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/services.rs"));
}

/// The methods of the services, by their path, and how each streams.
pub use self::generated::METHODS;
pub use self::generated::{compat, health, replication, v1};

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

/// The clients that know `OxiaClient` by its former name get the same service.
macro_rules! forward {
    ($($stream:ident $(<$request:ident>)? $method:ident;)* ; $($unary:ident;)*) => {
        impl<T: v1::oxia_client_server::OxiaClient> compat::oxia_client_server::OxiaClient for T {
            $(
                type $stream = <T as v1::oxia_client_server::OxiaClient>::$stream;

                async fn $method(
                    &self,
                    request: Request<forward!(@request $($request)?)>,
                ) -> Result<Response<Self::$stream>, Status> {
                    v1::oxia_client_server::OxiaClient::$method(self, request).await
                }
            )*
            $(
                async fn $unary(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
                    v1::oxia_client_server::OxiaClient::$unary(self, request).await
                }
            )*
        }
    };
    (@request) => { Bytes };
    (@request Streaming) => { Streaming<Bytes> };
}

forward! {
    GetShardAssignmentsStream get_shard_assignments;
    WriteStreamStream<Streaming> write_stream;
    ReadStream read;
    ListStream list;
    RangeScanStream range_scan;
    GetSequenceUpdatesStream get_sequence_updates;
    GetNotificationsStream get_notifications;
    ;
    write;
    create_session;
    keep_alive;
    close_session;
}

#[cfg(test)]
#[path = "test/services.rs"]
mod tests;

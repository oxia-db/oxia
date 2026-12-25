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

//! The calls of a shard's leader to its followers, as Go's
//! `oxiad/dataserver/rpc/rpc_provider.go`: the streams of `Replicate` and
//! `SendSnapshot`, and `Truncate`, on the core's pool of connections.
//!
//! Go turns the errors of the calls into Oxia's with `FromGrpcError`. Here
//! they stay statuses, which a caller reads with
//! [`ProtocolError::from_status`](oxia_error::ProtocolError::from_status).

use std::marker::PhantomData;
use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use http::{HeaderMap, HeaderName, HeaderValue};
use oxia_dsapi::headers::{
    METADATA_INSTANCE_ID, METADATA_NAMESPACE, METADATA_SHARD_ID, METADATA_TERM,
};
use oxia_error::{Code, Status};
use oxia_proto::replication::{
    Ack, Append, SnapshotChunk, SnapshotResponse, TruncateRequest, TruncateResponse,
};
use oxia_rpc::client::{ClientPool, ClientStream};
use oxia_tls::ClientTlsConfig;

/// The deadline of `Truncate`: Go's `rpcTimeout`.
const RPC_TIMEOUT: Duration = Duration::from_secs(30);

const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";
const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";

/// Opens the streams of a leader to its followers, as Go's
/// `ReplicateStreamProvider`.
pub trait ReplicateStreamProvider {
    /// The stream of `Replicate`.
    type Replicate: ReplicateClient;
    /// The stream of `SendSnapshot`.
    type Snapshot: SendSnapshotClient;

    /// Opens `Replicate` to `follower`, its internal address, with the
    /// headers `namespace`, `shard-id` and `term`, and those of `metadata`,
    /// such as the split hash ranges, as Go's `GetReplicateStream`.
    ///
    /// # Errors
    ///
    /// The status that opening the stream failed with: `Unavailable` when the
    /// follower can't be dialed, `InvalidArgument` for an address that isn't
    /// `host:port`, and `Internal` for a header that HTTP/2 can't carry.
    fn get_replicate_stream(
        &self,
        follower: &str,
        namespace: &str,
        shard: i64,
        term: i64,
        metadata: &[(&'static str, String)],
    ) -> impl Future<Output = Result<Self::Replicate, Status>>;

    /// Opens `SendSnapshot` to `follower`, with the same headers as
    /// [`get_replicate_stream`](Self::get_replicate_stream), as Go's
    /// `SendSnapshot`.
    ///
    /// # Errors
    ///
    /// As [`get_replicate_stream`](Self::get_replicate_stream).
    fn send_snapshot(
        &self,
        follower: &str,
        namespace: &str,
        shard: i64,
        term: i64,
        metadata: &[(&'static str, String)],
    ) -> impl Future<Output = Result<Self::Snapshot, Status>>;
}

/// The calls of a leader to its followers, as Go's `ReplicationRpcProvider`
/// interface, which [`ReplicationRpcProvider`] implements: the leader is generic
/// over it.
pub trait ReplicationRpc: ReplicateStreamProvider {
    /// Calls `Truncate` on `follower` with `request`, as Go's `Truncate`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with.
    fn truncate(
        &self,
        follower: &str,
        request: &TruncateRequest,
    ) -> impl Future<Output = Result<TruncateResponse, Status>>;

    /// Closes the provider, as Go's `Close`: the calls of its streams that
    /// are still open end, and it opens no more.
    fn close(&self) -> impl Future<Output = ()>;
}

/// The stream of `Replicate`, as Go's `OxiaLogReplication_ReplicateClient`.
/// One task may send while another receives. Dropped, it cancels the call.
pub trait ReplicateClient {
    /// Sends `append`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, once it has.
    fn send(&self, append: &Append) -> impl Future<Output = Result<(), Status>>;

    /// The next acknowledgement, or None once the follower has ended the call
    /// with `Ok`, where Go returns `io.EOF`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, when it isn't `Ok`.
    fn recv(&self) -> impl Future<Output = Result<Option<Ack>, Status>>;
}

/// The stream of `SendSnapshot`, as Go's
/// `OxiaLogReplication_SendSnapshotClient`. Dropped, it cancels the call.
pub trait SendSnapshotClient {
    /// Sends `chunk`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, once it has.
    fn send(&self, chunk: &SnapshotChunk) -> impl Future<Output = Result<(), Status>>;

    /// Ends the snapshot, and returns the follower's answer.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, when it isn't `Ok`, or
    /// `Internal` when the follower answers with no message or more than one.
    fn close_and_recv(self) -> impl Future<Output = Result<SnapshotResponse, Status>>;
}

/// The stream of a call whose requests are `Req`, and its responses `Res`.
#[derive(Debug)]
pub struct TypedStream<Req, Res> {
    stream: ClientStream,
    messages: PhantomData<fn(&Req) -> Res>,
}

impl<Req: Message, Res: Message> TypedStream<Req, Res> {
    fn new(stream: ClientStream) -> Self {
        TypedStream {
            stream,
            messages: PhantomData,
        }
    }

    async fn send_message(&self, request: &Req) -> Result<(), Status> {
        self.stream.send_message(request.encode_to_bytes()).await
    }
}

/// The message in `bytes`, or `Internal`, as grpc-go fails a message that
/// doesn't decode.
fn decode<M: Message>(bytes: &[u8]) -> Result<M, Status> {
    M::decode_from_slice(bytes).map_err(|error| {
        let message = format!("grpc: failed to unmarshal the received message: {error}");
        Status::new(Code::Internal, message)
    })
}

impl ReplicateClient for TypedStream<Append, Ack> {
    async fn send(&self, append: &Append) -> Result<(), Status> {
        self.send_message(append).await
    }

    async fn recv(&self) -> Result<Option<Ack>, Status> {
        let message = self.stream.message().await?;
        message.map(|message| decode(&message)).transpose()
    }
}

impl SendSnapshotClient for TypedStream<SnapshotChunk, SnapshotResponse> {
    async fn send(&self, chunk: &SnapshotChunk) -> Result<(), Status> {
        self.send_message(chunk).await
    }

    async fn close_and_recv(self) -> Result<SnapshotResponse, Status> {
        self.stream.close_send();
        decode(&self.stream.single().await?)
    }
}

/// The calls of a core's leaders to their followers, as Go's
/// `ReplicationRpcProvider`, on a pool of connections of its own. Closed, the calls
/// of its streams fail with `Canceled`.
#[derive(Debug)]
pub struct ReplicationRpcProvider {
    pool: ClientPool,
}

impl ReplicationRpcProvider {
    /// A provider whose calls go over the TLS of `tls` if any, each with the
    /// header `instance-id` of `instance_id`, which it asks for each call, as
    /// Go's `NewReplicationRpcProvider` asks the manifest. The server makes
    /// `tls` once, from the options of the replication, for all its cores.
    pub fn new(
        tls: Option<ClientTlsConfig>,
        instance_id: impl Fn() -> String + 'static,
    ) -> Rc<Self> {
        let headers = Rc::new(move || vec![(METADATA_INSTANCE_ID, instance_id())]);
        Rc::new(ReplicationRpcProvider {
            pool: ClientPool::new(tls, Some(headers)),
        })
    }

    /// Calls `Truncate` on `follower` with `request`, within 30 s, as Go's
    /// `Truncate`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, such as the follower's, or
    /// `DeadlineExceeded` after 30 s.
    pub async fn truncate(
        &self,
        follower: &str,
        request: &TruncateRequest,
    ) -> Result<TruncateResponse, Status> {
        let client = self.pool.connect(follower)?;
        let request = request.encode_to_bytes();
        let timeout = Some(RPC_TIMEOUT);
        let response = client.invoke(TRUNCATE, request, HeaderMap::new(), timeout);
        decode(&response.await?)
    }

    /// Opens a stream of `method` to `follower`, with the headers of a shard.
    async fn open<Req: Message, Res: Message>(
        &self,
        method: &str,
        follower: &str,
        shard_headers: [(&'static str, String); 3],
        metadata: &[(&'static str, String)],
    ) -> Result<TypedStream<Req, Res>, Status> {
        let client = self.pool.connect(follower)?;
        let mut headers = HeaderMap::new();
        let fields = metadata.iter().cloned().chain(shard_headers);
        for (name, value) in fields {
            let value = HeaderValue::try_from(value)
                .map_err(|_| Status::new(Code::Internal, format!("malformed metadata {name:?}")))?;
            headers.append(HeaderName::from_static(name), value);
        }
        let stream = client.open(method, headers, None).await?;
        Ok(TypedStream::new(stream))
    }
}

/// The headers of a shard's streams.
fn shard_headers(namespace: &str, shard: i64, term: i64) -> [(&'static str, String); 3] {
    [
        (METADATA_NAMESPACE, namespace.to_owned()),
        (METADATA_SHARD_ID, shard.to_string()),
        (METADATA_TERM, term.to_string()),
    ]
}

impl ReplicationRpc for ReplicationRpcProvider {
    async fn truncate(
        &self,
        follower: &str,
        request: &TruncateRequest,
    ) -> Result<TruncateResponse, Status> {
        ReplicationRpcProvider::truncate(self, follower, request).await
    }

    async fn close(&self) {
        self.pool.close();
    }
}

impl ReplicateStreamProvider for ReplicationRpcProvider {
    type Replicate = TypedStream<Append, Ack>;
    type Snapshot = TypedStream<SnapshotChunk, SnapshotResponse>;

    async fn get_replicate_stream(
        &self,
        follower: &str,
        namespace: &str,
        shard: i64,
        term: i64,
        metadata: &[(&'static str, String)],
    ) -> Result<Self::Replicate, Status> {
        let headers = shard_headers(namespace, shard, term);
        self.open(REPLICATE, follower, headers, metadata).await
    }

    async fn send_snapshot(
        &self,
        follower: &str,
        namespace: &str,
        shard: i64,
        term: i64,
        metadata: &[(&'static str, String)],
    ) -> Result<Self::Snapshot, Status> {
        let headers = shard_headers(namespace, shard, term);
        self.open(SEND_SNAPSHOT, follower, headers, metadata).await
    }
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "test/rpc/mod.rs"]
pub mod tests;

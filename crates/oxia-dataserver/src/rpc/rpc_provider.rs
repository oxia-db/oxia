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
//! [`ProtocolError::from_status`](oxia_common::constant::ProtocolError::from_status).

use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;

use http::{HeaderMap, HeaderName, HeaderValue};
use oxia_common::constant::{
    METADATA_INSTANCE_ID, METADATA_NAMESPACE, METADATA_SHARD_ID, METADATA_TERM,
};
use oxia_common::rpc::client_pool::ClientPool;
use oxia_common::rpc::connection::{Dialer, GenericClientStream};
use oxia_common::rpc::grpc::{Code, Status};
use oxia_common::rpc::grpcmetrics::RpcType;
use oxia_common::rpc::metadata::MetadataValueSupplier;
use oxia_common::security::ClientTlsConfig;
use oxia_proto::replication::{
    Ack, Append, SnapshotChunk, SnapshotResponse, TruncateRequest, TruncateResponse,
};
use oxia_runtime::Runtime;

#[cfg(test)]
pub(crate) mod tests;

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

impl ReplicateClient for GenericClientStream<Append, Ack> {
    async fn send(&self, append: &Append) -> Result<(), Status> {
        GenericClientStream::send(self, append).await
    }

    async fn recv(&self) -> Result<Option<Ack>, Status> {
        GenericClientStream::recv(self).await
    }
}

impl SendSnapshotClient for GenericClientStream<SnapshotChunk, SnapshotResponse> {
    async fn send(&self, chunk: &SnapshotChunk) -> Result<(), Status> {
        GenericClientStream::send(self, chunk).await
    }

    async fn close_and_recv(self) -> Result<SnapshotResponse, Status> {
        GenericClientStream::close_and_recv(&self).await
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
    /// A provider whose calls run on `runtime`, through `dialer` and over the
    /// TLS of `tls` if any, each with the header `instance-id` of
    /// `instance_id`, which it asks for each call, as Go's
    /// `NewReplicationRpcProvider` asks the manifest. The server makes `tls`
    /// once, from the options of the replication, for all its cores.
    pub fn new(
        runtime: Runtime,
        tls: Option<ClientTlsConfig>,
        dialer: Rc<dyn Dialer>,
        instance_id: impl Fn() -> String + 'static,
    ) -> Rc<Self> {
        let supplier: MetadataValueSupplier =
            Rc::new(move || HashMap::from([(METADATA_INSTANCE_ID.to_owned(), instance_id())]));
        Rc::new(ReplicationRpcProvider {
            pool: ClientPool::new(&runtime, tls, Some(supplier)).with_dialer(dialer),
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
        let connection = self.pool.get_replication_rpc(follower)?;
        let stream = connection
            .new_stream(
                TRUNCATE,
                RpcType::Unary,
                HeaderMap::new(),
                Some(RPC_TIMEOUT),
            )
            .await?;
        let stream = GenericClientStream::<TruncateRequest, TruncateResponse>::new(stream);
        stream.send(request).await?;
        stream.close_and_recv().await
    }

    /// Opens a stream of `method` to `follower`, with the headers of a shard.
    async fn open<Req: buffa::Message, Res: buffa::Message>(
        &self,
        method: &str,
        rpc_type: RpcType,
        follower: &str,
        shard_headers: [(&'static str, String); 3],
        metadata: &[(&'static str, String)],
    ) -> Result<GenericClientStream<Req, Res>, Status> {
        let connection = self.pool.get_replication_rpc(follower)?;
        let mut headers = HeaderMap::new();
        let fields = metadata.iter().cloned().chain(shard_headers);
        for (name, value) in fields {
            let value = HeaderValue::try_from(value)
                .map_err(|_| Status::new(Code::Internal, format!("malformed metadata {name:?}")))?;
            headers.append(HeaderName::from_static(name), value);
        }
        let stream = connection
            .new_stream(method, rpc_type, headers, None)
            .await?;
        Ok(GenericClientStream::new(stream))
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
    type Replicate = GenericClientStream<Append, Ack>;
    type Snapshot = GenericClientStream<SnapshotChunk, SnapshotResponse>;

    async fn get_replicate_stream(
        &self,
        follower: &str,
        namespace: &str,
        shard: i64,
        term: i64,
        metadata: &[(&'static str, String)],
    ) -> Result<Self::Replicate, Status> {
        let headers = shard_headers(namespace, shard, term);
        self.open(REPLICATE, RpcType::BidiStream, follower, headers, metadata)
            .await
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
        self.open(
            SEND_SNAPSHOT,
            RpcType::ClientStream,
            follower,
            headers,
            metadata,
        )
        .await
    }
}

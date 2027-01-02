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

//! The calls of the leaders of a slot to their followers, on the slot's pool of connections.

use std::marker::PhantomData;
use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::Request;
use http::{HeaderMap, HeaderName, HeaderValue};
use oxia_error::{Code, Status};
use oxia_proto::replication::{
    Ack, Append, SnapshotChunk, SnapshotResponse, TruncateRequest, TruncateResponse,
};
use oxia_proto::services::decode_response;
use oxia_proto::services::replication::oxia_log_replication_client::OxiaLogReplicationClient;
use oxia_rpc::client::{ClientPool, ClientStream};
use oxia_rpc::headers::{
    METADATA_INSTANCE_ID, METADATA_NAMESPACE, METADATA_SHARD_ID, METADATA_TERM,
};
use oxia_tls::ClientTlsConfig;

use super::{ReplicateClient, ReplicateStreamProvider, ReplicationProvider, SendSnapshotClient};

/// The deadline of `Truncate`: Go's `rpcTimeout`.
const RPC_TIMEOUT: Duration = Duration::from_secs(30);

const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";

/// The stream of a call whose requests are `Req`, and its responses `Res`.
///
/// Not a generated client's, which takes the requests as a stream: that would put a channel before
/// each entry, and it returns only with the headers of the response, which Go's follower sends with
/// its first ack. And a snapshot whose files can't be read would end as one that is complete.
#[derive(Debug)]
pub struct TypedStream<Req, Res> {
    stream: ClientStream,
    messages: PhantomData<fn(&Req) -> Res>,
}

impl<Req: Message, Res: Message> TypedStream<Req, Res> {
    async fn send_message(&self, request: &Req) -> Result<(), Status> {
        self.stream.send_message(request.encode_to_bytes()).await
    }
}

impl ReplicateClient for TypedStream<Append, Ack> {
    async fn send(&self, append: Bytes) -> Result<(), Status> {
        self.stream.send_message(append).await
    }

    async fn recv(&self) -> Result<Option<Ack>, Status> {
        let message = self.stream.message().await?;
        message.map(|message| decode_response(&message)).transpose()
    }
}

impl SendSnapshotClient for TypedStream<SnapshotChunk, SnapshotResponse> {
    async fn send(&self, chunk: &SnapshotChunk) -> Result<(), Status> {
        self.send_message(chunk).await
    }

    async fn close_and_recv(self) -> Result<SnapshotResponse, Status> {
        self.stream.close_send();
        decode_response(&self.stream.single().await?)
    }
}

/// The calls of a slot's leaders to their followers, as Go's
/// `ReplicationRpcProvider`, on a pool of connections of its own. Closed, the calls
/// of its streams fail with `Canceled`.
#[derive(Debug)]
pub struct GrpcReplicationProvider {
    pool: ClientPool,
}

impl GrpcReplicationProvider {
    /// A provider whose calls go over the TLS of `tls` if any, each with the
    /// header `instance-id` of `instance_id`, which it asks for each call, as
    /// Go's `NewReplicationRpcProvider` asks the manifest. The server makes
    /// `tls` once, from the configuration of the replication, for all its slots.
    pub fn new(
        tls: Option<ClientTlsConfig>,
        instance_id: impl Fn() -> String + 'static,
    ) -> Rc<Self> {
        let headers = Rc::new(move || vec![(METADATA_INSTANCE_ID, instance_id())]);
        Rc::new(GrpcReplicationProvider {
            pool: ClientPool::new(tls, Some(headers)),
        })
    }

    /// Opens a stream of `method` to `follower`, with the headers of a shard.
    async fn open<Req: Message, Res: Message>(
        &self,
        method: &str,
        follower: &str,
        shard_headers: [(&'static str, String); 3],
        metadata: &[(&'static str, String)],
    ) -> Result<TypedStream<Req, Res>, Status> {
        let client = self.pool.client(follower)?;
        let mut headers = HeaderMap::new();
        let fields = metadata.iter().cloned().chain(shard_headers);
        for (name, value) in fields {
            let value = HeaderValue::try_from(value)
                .map_err(|_| Status::new(Code::Internal, format!("malformed metadata {name:?}")))?;
            headers.append(HeaderName::from_static(name), value);
        }
        Ok(TypedStream {
            stream: client.open(method, headers, None).await?,
            messages: PhantomData,
        })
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

impl ReplicationProvider for GrpcReplicationProvider {
    async fn truncate(
        &self,
        follower: &str,
        request: TruncateRequest,
    ) -> Result<TruncateResponse, Status> {
        let mut request = Request::new(request);
        request.set_timeout(RPC_TIMEOUT);
        let client = OxiaLogReplicationClient::new(self.pool.client(follower)?);
        Ok(client.truncate(request).await?.into_inner())
    }

    async fn close(&self) {
        self.pool.close();
    }
}

impl ReplicateStreamProvider for GrpcReplicationProvider {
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

#[cfg(test)]
#[path = "../test/transport/provider.rs"]
mod tests;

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

use std::time::Duration;

use buffa::Message;
use http::{HeaderMap, HeaderValue};
use oxia_config::DEFAULT_NAMESPACE;
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetResponse, PutRequest, PutResponse, ReadRequest, ReadResponse,
    Status as KvStatus, WriteRequest, WriteResponse,
};
use oxia_rpc::client_pool::ClientPool;
use oxia_rpc::grpc::{METADATA_NAMESPACE, METADATA_SHARD_ID};
use oxia_rpc::grpcmetrics::RpcType;

use super::cluster::Cluster;
use super::coordinator::SHARD;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// A client of the shard that a [`Coordinator`](super::Coordinator) drives,
/// outside the machines of the cluster, which calls the public port of the server it is
/// told is the leader.
pub struct Client<'c> {
    cluster: &'c Cluster,
    pool: ClientPool,
}

impl<'c> Client<'c> {
    /// A client of `cluster`, outside its machines.
    #[must_use]
    pub fn new(cluster: &'c Cluster) -> Self {
        let pool = ClientPool::new(cluster.runtime(), None, None);
        Client { cluster, pool }
    }

    /// Puts `value` in `key` through server `i`, and returns the status of the
    /// put.
    ///
    /// # Errors
    ///
    /// The status that the call failed with: whether the put was applied is
    /// then unknown.
    pub async fn put(&self, i: usize, key: &str, value: &[u8]) -> Result<KvStatus, Status> {
        let put = self.write(i, key, value).await?;
        Ok(put.status.as_known().unwrap_or_default())
    }

    /// Puts `value` in `key`, on server `i`, and returns the response of the
    /// put, with the version that the put made.
    ///
    /// # Errors
    ///
    /// The status that the call failed with: the put may or may not be
    /// applied.
    pub async fn write(&self, i: usize, key: &str, value: &[u8]) -> Result<PutResponse, Status> {
        let request = WriteRequest {
            shard: Some(SHARD),
            puts: vec![PutRequest {
                key: key.into(),
                value: value.to_vec(),
                ..PutRequest::default()
            }],
            ..WriteRequest::default()
        };
        let response = self.write_call(i, &request).await?;
        let response = decode::<WriteResponse>(&response)?;
        Ok(response.puts.into_iter().next().unwrap_or_default())
    }

    /// Applies `request` on a write stream of its own, as a client writes,
    /// which ends, dropped, once the response arrives.
    async fn write_call(&self, i: usize, request: &WriteRequest) -> Result<bytes::Bytes, Status> {
        let connection = self.pool.replication_rpc(&self.cluster.public_address(i))?;
        let mut headers = HeaderMap::new();
        headers.insert(METADATA_SHARD_ID, HeaderValue::from(SHARD));
        headers.insert(
            METADATA_NAMESPACE,
            HeaderValue::from_static(DEFAULT_NAMESPACE),
        );
        let stream = connection
            .new_stream(
                "/io.oxia.proto.v1.OxiaClient/WriteStream",
                RpcType::BidiStream,
                headers,
                Some(REQUEST_TIMEOUT),
            )
            .await?;
        stream.send_msg(request.encode_to_bytes()).await?;
        let response = stream.recv_msg().await?;
        response.ok_or_else(|| Status::new(Code::Internal, "no response"))
    }

    /// The value of `key` that server `i` reads, if any.
    ///
    /// # Errors
    ///
    /// The status that the call failed with.
    pub async fn get(&self, i: usize, key: &str) -> Result<Option<Vec<u8>>, Status> {
        let get = self.read(i, key).await?;
        Ok(get
            .filter(|get| get.status == KvStatus::OK)
            .and_then(|get| get.value))
    }

    /// The record of `key` that server `i` reads, with its version, if it has
    /// one: a read of a test's checks, once its faults are healed.
    ///
    /// # Errors
    ///
    /// The status that the call failed with.
    pub async fn check_get(&self, i: usize, key: &str) -> Result<Option<GetResponse>, Status> {
        let get = self.read(i, key).await?;
        Ok(get.filter(|get| get.status == KvStatus::OK))
    }

    async fn read(&self, i: usize, key: &str) -> Result<Option<GetResponse>, Status> {
        let request = ReadRequest {
            shard: Some(SHARD),
            gets: vec![GetRequest {
                key: key.into(),
                include_value: true,
                ..GetRequest::default()
            }],
            ..ReadRequest::default()
        };
        let response = self
            .call(i, "Read", RpcType::ServerStream, &request)
            .await?;
        let response = decode::<ReadResponse>(&response)?;
        Ok(response.gets.into_iter().next())
    }

    async fn call(
        &self,
        i: usize,
        method: &str,
        rpc_type: RpcType,
        request: &impl Message,
    ) -> Result<bytes::Bytes, Status> {
        let connection = self.pool.replication_rpc(&self.cluster.public_address(i))?;
        let method = format!("/io.oxia.proto.v1.OxiaClient/{method}");
        let stream = connection
            .new_stream(&method, rpc_type, HeaderMap::new(), Some(REQUEST_TIMEOUT))
            .await?;
        stream.send_msg(request.encode_to_bytes()).await?;
        stream.close_send();
        let response = stream.recv_msg().await?;
        response.ok_or_else(|| Status::new(Code::Internal, "no response"))
    }
}

impl std::fmt::Debug for Client<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

fn decode<M: Message + Default>(bytes: &[u8]) -> Result<M, Status> {
    M::decode_from_slice(bytes).map_err(|error| Status::new(Code::Internal, error.to_string()))
}

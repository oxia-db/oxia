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
use http::HeaderMap;
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetResponse, ListRequest, ListResponse, PutRequest, PutResponse, RangeScanRequest,
    RangeScanResponse, ReadRequest, ReadResponse, Status as KvStatus, WriteRequest, WriteResponse,
};
use oxia_rpc::client_pool::ClientPool;
use oxia_rpc::grpcmetrics::RpcType;
use oxia_rpc::sim_faults::NO_FAULTS;

use super::cluster::Cluster;
use super::coordinator::SHARD;

#[cfg(test)]
#[path = "test/client.rs"]
mod tests;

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
        let put = PutRequest {
            key: key.into(),
            value: value.to_vec(),
            ..PutRequest::default()
        };
        self.write_put(i, put).await
    }

    /// Writes `put` on server `i`, with its secondary indexes, its expected
    /// version or its session, and returns the response of the put.
    ///
    /// # Errors
    ///
    /// The status that the call failed with: the put may or may not be
    /// applied.
    pub async fn write_put(&self, i: usize, put: PutRequest) -> Result<PutResponse, Status> {
        let request = WriteRequest {
            shard: Some(SHARD),
            puts: vec![put],
            ..WriteRequest::default()
        };
        let metadata = HeaderMap::new();
        let response = self
            .call(i, "Write", RpcType::Unary, &request, metadata)
            .await?;
        let response = decode::<WriteResponse>(&response)?;
        Ok(response.puts.into_iter().next().unwrap_or_default())
    }

    /// The value of `key` that server `i` reads, if any.
    ///
    /// # Errors
    ///
    /// The status that the call failed with.
    pub async fn get(&self, i: usize, key: &str) -> Result<Option<Vec<u8>>, Status> {
        let get = self.read(i, equal(key), HeaderMap::new()).await?;
        Ok(get
            .filter(|get| get.status == KvStatus::OK)
            .and_then(|get| get.value))
    }

    /// The record of `key` that server `i` reads, with its version, if it has
    /// one: a read of a test's checks, which the gRPC faults leave alone
    /// ([`NO_FAULTS`]).
    ///
    /// # Errors
    ///
    /// The status that the call failed with.
    pub async fn check_get(&self, i: usize, key: &str) -> Result<Option<GetResponse>, Status> {
        let mut metadata = HeaderMap::new();
        metadata.insert(NO_FAULTS, http::HeaderValue::from_static("1"));
        let get = self.read(i, equal(key), metadata).await?;
        Ok(get.filter(|get| get.status == KvStatus::OK))
    }

    /// What server `i` answers to `get`, with a comparison or a secondary
    /// index, whatever its status.
    ///
    /// # Errors
    ///
    /// The status that the call failed with.
    pub async fn get_with(&self, i: usize, get: GetRequest) -> Result<Option<GetResponse>, Status> {
        self.read(i, get, HeaderMap::new()).await
    }

    /// The keys that server `i` lists for `request`, on the shard of the
    /// coordinator, from every response of the stream.
    ///
    /// # Errors
    ///
    /// The status that the call failed with, even after some responses.
    pub async fn list(&self, i: usize, mut request: ListRequest) -> Result<Vec<Vec<u8>>, Status> {
        request.shard = Some(SHARD);
        let responses = self.call_stream(i, "List", &request).await?;
        let mut keys = Vec::new();
        for response in responses {
            keys.extend(decode::<ListResponse>(&response)?.keys);
        }
        Ok(keys)
    }

    /// The records that server `i` scans for `request`, on the shard of the
    /// coordinator, from every response of the stream.
    ///
    /// # Errors
    ///
    /// The status that the call failed with, even after some responses.
    pub async fn range_scan(
        &self,
        i: usize,
        mut request: RangeScanRequest,
    ) -> Result<Vec<GetResponse>, Status> {
        request.shard = Some(SHARD);
        let responses = self.call_stream(i, "RangeScan", &request).await?;
        let mut records = Vec::new();
        for response in responses {
            records.extend(decode::<RangeScanResponse>(&response)?.records);
        }
        Ok(records)
    }

    async fn read(
        &self,
        i: usize,
        get: GetRequest,
        metadata: HeaderMap,
    ) -> Result<Option<GetResponse>, Status> {
        let request = ReadRequest {
            shard: Some(SHARD),
            gets: vec![get],
            ..ReadRequest::default()
        };
        let response = self
            .call(i, "Read", RpcType::ServerStream, &request, metadata)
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
        metadata: HeaderMap,
    ) -> Result<bytes::Bytes, Status> {
        let connection = self.pool.replication_rpc(&self.cluster.public_address(i))?;
        let method = format!("/io.oxia.proto.v1.OxiaClient/{method}");
        let stream = connection
            .new_stream(&method, rpc_type, metadata, Some(REQUEST_TIMEOUT))
            .await?;
        stream.send_msg(request.encode_to_bytes()).await?;
        stream.close_send();
        let response = stream.recv_msg().await?;
        response.ok_or_else(|| Status::new(Code::Internal, "no response"))
    }

    async fn call_stream(
        &self,
        i: usize,
        method: &str,
        request: &impl Message,
    ) -> Result<Vec<bytes::Bytes>, Status> {
        let connection = self.pool.replication_rpc(&self.cluster.public_address(i))?;
        let method = format!("/io.oxia.proto.v1.OxiaClient/{method}");
        let stream = connection
            .new_stream(
                &method,
                RpcType::ServerStream,
                HeaderMap::new(),
                Some(REQUEST_TIMEOUT),
            )
            .await?;
        stream.send_msg(request.encode_to_bytes()).await?;
        stream.close_send();
        let mut responses = Vec::new();
        while let Some(response) = stream.recv_msg().await? {
            responses.push(response);
        }
        Ok(responses)
    }
}

impl std::fmt::Debug for Client<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

fn equal(key: &str) -> GetRequest {
    GetRequest {
        key: key.into(),
        include_value: true,
        ..GetRequest::default()
    }
}

fn decode<M: Message + Default>(bytes: &[u8]) -> Result<M, Status> {
    M::decode_from_slice(bytes).map_err(|error| Status::new(Code::Internal, error.to_string()))
}

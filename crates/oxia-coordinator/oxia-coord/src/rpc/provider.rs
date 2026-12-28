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

//! The calls of the coordinator to the data servers, on its pool of connections.

use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use http::HeaderMap;
use oxia_error::{Code, Status};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse};
use oxia_proto::io::oxia::proto::v1::{DataServerIdentity, ShardAssignments};
use oxia_proto::replication::{
    AddFollowerRequest, AddFollowerResponse, BecomeLeaderRequest, BecomeLeaderResponse,
    DeleteShardRequest, DeleteShardResponse, FreezeShardRequest, FreezeShardResponse,
    GetInfoRequest, GetInfoResponse, GetStatusRequest, GetStatusResponse, HandshakeRequest,
    HandshakeResponse, HandshakeStatus, NewTermRequest, NewTermResponse, RemoveObserverRequest,
    RemoveObserverResponse,
};
use oxia_rpc::client::{ClientPool, ClientStream};
use oxia_rpc::headers::METADATA_INSTANCE_ID;
use oxia_tls::ClientTlsConfig;

use super::{AssignmentsStream, CoordinationProvider, HealthWatch};
use crate::error::CoordinatorError;

#[cfg(test)]
#[path = "../test/rpc/provider.rs"]
mod tests;

/// The limit of a call that has one: Go's `DefaultRpcTimeout`.
const RPC_TIMEOUT: Option<Duration> = Some(Duration::from_secs(30));

const PUSH_SHARD_ASSIGNMENTS: &str = "/replication.OxiaCoordination/PushShardAssignments";
const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";
const GET_INFO: &str = "/replication.OxiaCoordination/GetInfo";
const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";
const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";
const HEALTH_WATCH: &str = "/grpc.health.v1.Health/Watch";

/// The calls to the data servers over gRPC, as Go's `defaultControllerRPCProvider`: on one connection
/// to each server, whatever the server says of its health, which is the coordinator's to judge.
///
/// The future of a call of grpc-compio is about 22 KB, and an election, a split or a task that awaits a
/// call would hold it inline, then double it at each layer that takes a future and awaits it: so the
/// calls are on the heap, and the futures above them stay small enough for the stack that moves them.
#[derive(Debug)]
pub struct GrpcCoordinationProvider {
    pool: ClientPool,
}

impl GrpcCoordinationProvider {
    /// A provider whose calls go over the TLS of `tls`, if any, and name the instance of the cluster,
    /// `instance_id`, in the header `instance-id`.
    #[must_use]
    pub fn new(tls: Option<ClientTlsConfig>, instance_id: String) -> Self {
        let headers = Rc::new(move || vec![(METADATA_INSTANCE_ID, instance_id.clone())]);
        GrpcCoordinationProvider {
            pool: ClientPool::new(tls, Some(headers)).without_health_checks(),
        }
    }

    /// Calls the unary `method` on `server` with `request`, within `timeout`, if any.
    async fn invoke<Req: Message, Res: Message>(
        &self,
        server: &DataServerIdentity,
        method: &str,
        request: &Req,
        timeout: Option<Duration>,
    ) -> Result<Res, CoordinatorError> {
        let client = self.pool.connect(&server.internal)?;
        let request = request.encode_to_bytes();
        // On the heap, as the type says
        let response = Box::pin(client.invoke(method, request, HeaderMap::new(), timeout));
        decode(&response.await?)
    }
}

/// The message in `bytes`, or `Internal`, as grpc-go fails a message that doesn't decode.
fn decode<M: Message>(bytes: &[u8]) -> Result<M, CoordinatorError> {
    M::decode_from_slice(bytes).map_err(|error| {
        let message = format!("grpc: failed to unmarshal the received message: {error}");
        Status::internal(message).into()
    })
}

impl CoordinationProvider for GrpcCoordinationProvider {
    type Assignments = GrpcAssignmentsStream;
    type Health = GrpcHealthWatch;

    async fn push_shard_assignments(
        &self,
        server: &DataServerIdentity,
    ) -> Result<GrpcAssignmentsStream, CoordinatorError> {
        let client = self.pool.connect(&server.internal)?;
        // On the heap, as the type says
        let stream = Box::pin(client.open(PUSH_SHARD_ASSIGNMENTS, HeaderMap::new(), None));
        Ok(GrpcAssignmentsStream {
            stream: stream.await?,
        })
    }

    async fn new_term(
        &self,
        server: &DataServerIdentity,
        request: &NewTermRequest,
    ) -> Result<NewTermResponse, CoordinatorError> {
        self.invoke(server, NEW_TERM, request, RPC_TIMEOUT).await
    }

    async fn become_leader(
        &self,
        server: &DataServerIdentity,
        request: &BecomeLeaderRequest,
    ) -> Result<BecomeLeaderResponse, CoordinatorError> {
        self.invoke(server, BECOME_LEADER, request, None).await
    }

    async fn add_follower(
        &self,
        server: &DataServerIdentity,
        request: &AddFollowerRequest,
    ) -> Result<AddFollowerResponse, CoordinatorError> {
        self.invoke(server, ADD_FOLLOWER, request, RPC_TIMEOUT)
            .await
    }

    async fn get_status(
        &self,
        server: &DataServerIdentity,
        request: &GetStatusRequest,
    ) -> Result<GetStatusResponse, CoordinatorError> {
        self.invoke(server, GET_STATUS, request, RPC_TIMEOUT).await
    }

    async fn delete_shard(
        &self,
        server: &DataServerIdentity,
        request: &DeleteShardRequest,
    ) -> Result<DeleteShardResponse, CoordinatorError> {
        self.invoke(server, DELETE_SHARD, request, RPC_TIMEOUT)
            .await
    }

    async fn handshake(
        &self,
        server: &DataServerIdentity,
        request: &HandshakeRequest,
    ) -> Result<HandshakeResponse, CoordinatorError> {
        match self.invoke(server, HANDSHAKE, request, RPC_TIMEOUT).await {
            Err(CoordinatorError::CallFailed(status)) if status.code() == Code::Unimplemented => {}
            answered => return answered,
        }
        let info: GetInfoResponse = self
            .invoke(server, GET_INFO, &GetInfoRequest::default(), RPC_TIMEOUT)
            .await?;
        Ok(HandshakeResponse {
            status: HandshakeStatus::HANDSHAKE_STATUS_ALREADY_BOUND.into(),
            features_supported: info.features_supported,
            ..Default::default()
        })
    }

    async fn remove_observer(
        &self,
        server: &DataServerIdentity,
        request: &RemoveObserverRequest,
    ) -> Result<RemoveObserverResponse, CoordinatorError> {
        self.invoke(server, REMOVE_OBSERVER, request, RPC_TIMEOUT)
            .await
    }

    async fn freeze_shard(
        &self,
        server: &DataServerIdentity,
        request: &FreezeShardRequest,
    ) -> Result<FreezeShardResponse, CoordinatorError> {
        self.invoke(server, FREEZE_SHARD, request, RPC_TIMEOUT)
            .await
    }

    async fn check_health(
        &self,
        server: &DataServerIdentity,
    ) -> Result<ServingStatus, CoordinatorError> {
        let request = HealthCheckRequest::default();
        let response: HealthCheckResponse = self
            .invoke(server, HEALTH_CHECK, &request, RPC_TIMEOUT)
            .await?;
        Ok(serving_status(&response))
    }

    async fn watch_health(
        &self,
        server: &DataServerIdentity,
    ) -> Result<GrpcHealthWatch, CoordinatorError> {
        let client = self.pool.connect(&server.internal)?;
        // On the heap, as the type says
        let stream = Box::pin(client.open(HEALTH_WATCH, HeaderMap::new(), None)).await?;
        let request = HealthCheckRequest::default();
        Box::pin(stream.send_last_message(request.encode_to_bytes())).await?;
        Ok(GrpcHealthWatch { stream })
    }

    fn close(&self) {
        self.pool.close();
    }
}

/// What a server says of its health: `UNKNOWN` for a status that this version doesn't know.
fn serving_status(response: &HealthCheckResponse) -> ServingStatus {
    let status = response.status.as_known();
    status.unwrap_or(ServingStatus::UNKNOWN)
}

/// The stream of `PushShardAssignments` to a data server, over gRPC.
#[derive(Debug)]
pub struct GrpcAssignmentsStream {
    stream: ClientStream,
}

impl AssignmentsStream for GrpcAssignmentsStream {
    async fn send(&self, assignments: &ShardAssignments) -> Result<(), CoordinatorError> {
        let sent = self.stream.send_message(assignments.encode_to_bytes());
        if sent.await.is_err() {
            // It fails only once the call has ended, and doesn't always say why
            return Err(self.ended().await);
        }
        Ok(())
    }

    async fn ended(&self) -> CoordinatorError {
        loop {
            match self.stream.message().await {
                // The one response, which says nothing, and comes before the end
                Ok(Some(_)) => {}
                Ok(None) => return CoordinatorError::StreamEnded,
                Err(status) => return status.into(),
            }
        }
    }
}

/// The stream of the health of a data server, over gRPC.
#[derive(Debug)]
pub struct GrpcHealthWatch {
    stream: ClientStream,
}

impl HealthWatch for GrpcHealthWatch {
    async fn next_status(&self) -> Result<ServingStatus, CoordinatorError> {
        let message = self.stream.message().await?;
        let message = message.ok_or(CoordinatorError::StreamEnded)?;
        Ok(serving_status(&decode(&message)?))
    }
}

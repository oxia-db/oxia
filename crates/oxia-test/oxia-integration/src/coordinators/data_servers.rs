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

//! The calls of the coordinators to the data servers, which are recorded.

use std::sync::Arc;

use oxia_coord_ctl::error::CtlError;
use oxia_coord_ctl::rpc::{
    CoordinationProvider, GrpcAssignmentsStream, GrpcCoordinationProvider, GrpcHealthWatch,
};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::io::oxia::proto::v1::DataServerIdentity;
use oxia_proto::replication::{
    AddFollowerRequest, AddFollowerResponse, BecomeLeaderRequest, BecomeLeaderResponse,
    DeleteShardRequest, DeleteShardResponse, FreezeShardRequest, FreezeShardResponse,
    GetStatusRequest, GetStatusResponse, HandshakeRequest, HandshakeResponse, NewTermRequest,
    NewTermResponse, RemoveObserverRequest, RemoveObserverResponse,
};

use super::record::{Call, Method, Record, Step};

#[cfg(test)]
#[path = "../test/coordinators/data_servers.rs"]
mod tests;

/// The calls of one leadership of a coordinator, over gRPC, as in a real cluster.
pub(super) struct RecordedCalls {
    coordinator: usize,
    leadership: usize,
    record: Arc<Record>,
    calls: GrpcCoordinationProvider,
}

impl RecordedCalls {
    pub(super) fn new(
        coordinator: usize,
        record: Arc<Record>,
        calls: GrpcCoordinationProvider,
    ) -> Self {
        RecordedCalls {
            coordinator,
            leadership: record.start_leadership(),
            record,
            calls,
        }
    }

    /// Makes a call, whose steps are recorded.
    async fn call<T>(
        &self,
        method: Method,
        server: &DataServerIdentity,
        shard: i64,
        term: i64,
        answer: impl Future<Output = Result<T, CtlError>>,
    ) -> Result<T, CtlError> {
        let call = Call {
            coordinator: self.coordinator,
            leadership: self.leadership,
            method,
            data_server: server.name_or_default().to_owned(),
            shard,
            term,
        };
        self.record.step(self.coordinator, Step::Call(&call)).await;
        let answer = answer.await?;
        self.record
            .step(self.coordinator, Step::Answered(&call))
            .await;
        Ok(answer)
    }
}

impl CoordinationProvider for RecordedCalls {
    type Assignments = GrpcAssignmentsStream;
    type Health = GrpcHealthWatch;

    async fn push_shard_assignments(
        &self,
        server: &DataServerIdentity,
    ) -> Result<GrpcAssignmentsStream, CtlError> {
        self.calls.push_shard_assignments(server).await
    }

    async fn new_term(
        &self,
        server: &DataServerIdentity,
        request: &NewTermRequest,
    ) -> Result<NewTermResponse, CtlError> {
        let (shard, term) = (request.shard, request.term);
        let answer = self.calls.new_term(server, request);
        self.call(Method::NewTerm, server, shard, term, answer)
            .await
    }

    async fn become_leader(
        &self,
        server: &DataServerIdentity,
        request: &BecomeLeaderRequest,
    ) -> Result<BecomeLeaderResponse, CtlError> {
        let (shard, term) = (request.shard, request.term);
        let answer = self.calls.become_leader(server, request);
        self.call(Method::BecomeLeader, server, shard, term, answer)
            .await
    }

    async fn add_follower(
        &self,
        server: &DataServerIdentity,
        request: &AddFollowerRequest,
    ) -> Result<AddFollowerResponse, CtlError> {
        let (shard, term) = (request.shard, request.term);
        let answer = self.calls.add_follower(server, request);
        self.call(Method::AddFollower, server, shard, term, answer)
            .await
    }

    async fn get_status(
        &self,
        server: &DataServerIdentity,
        request: &GetStatusRequest,
    ) -> Result<GetStatusResponse, CtlError> {
        let answer = self.calls.get_status(server, request);
        self.call(Method::GetStatus, server, request.shard, -1, answer)
            .await
    }

    async fn delete_shard(
        &self,
        server: &DataServerIdentity,
        request: &DeleteShardRequest,
    ) -> Result<DeleteShardResponse, CtlError> {
        let (shard, term) = (request.shard, request.term);
        let answer = self.calls.delete_shard(server, request);
        self.call(Method::DeleteShard, server, shard, term, answer)
            .await
    }

    async fn handshake(
        &self,
        server: &DataServerIdentity,
        request: &HandshakeRequest,
    ) -> Result<HandshakeResponse, CtlError> {
        self.calls.handshake(server, request).await
    }

    async fn remove_observer(
        &self,
        server: &DataServerIdentity,
        request: &RemoveObserverRequest,
    ) -> Result<RemoveObserverResponse, CtlError> {
        let (shard, term) = (request.shard, request.term);
        let answer = self.calls.remove_observer(server, request);
        self.call(Method::RemoveObserver, server, shard, term, answer)
            .await
    }

    async fn freeze_shard(
        &self,
        server: &DataServerIdentity,
        request: &FreezeShardRequest,
    ) -> Result<FreezeShardResponse, CtlError> {
        let (shard, term) = (request.shard, request.term);
        let answer = self.calls.freeze_shard(server, request);
        self.call(Method::FreezeShard, server, shard, term, answer)
            .await
    }

    async fn check_health(&self, server: &DataServerIdentity) -> Result<ServingStatus, CtlError> {
        self.calls.check_health(server).await
    }

    async fn watch_health(&self, server: &DataServerIdentity) -> Result<GrpcHealthWatch, CtlError> {
        self.calls.watch_health(server).await
    }

    fn close(&self) {
        self.calls.close();
    }
}

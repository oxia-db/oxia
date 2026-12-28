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

//! The data servers that a test scripts, which the coordinator calls.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::io::oxia::proto::v1::DataServerIdentity;
use oxia_proto::replication::{
    AddFollowerRequest, AddFollowerResponse, BecomeLeaderRequest, BecomeLeaderResponse,
    DeleteShardRequest, DeleteShardResponse, FreezeShardRequest, FreezeShardResponse,
    GetStatusRequest, GetStatusResponse, HandshakeRequest, HandshakeResponse, NewTermRequest,
    NewTermResponse, RemoveObserverRequest, RemoveObserverResponse,
};

use super::assignments::FakeAssignmentsStream;
use super::data_server::FakeDataServer;
use super::health::FakeHealthWatch;
use crate::error::CoordinatorError;
use crate::rpc::CoordinationProvider;

/// The data servers that a test scripts, as Go's `RpcProvider` of `rpctest`: one for each internal
/// address that the coordinator calls, or that the test asks for.
#[derive(Default)]
pub struct FakeDataServers {
    servers: RefCell<BTreeMap<String, Rc<FakeDataServer>>>,
}

impl FakeDataServers {
    /// The data server of `identity`, which the test scripts.
    pub fn get(&self, identity: &DataServerIdentity) -> Rc<FakeDataServer> {
        let mut servers = self.servers.borrow_mut();
        let server = servers.entry(identity.internal.clone());
        Rc::clone(server.or_insert_with(|| Rc::new(FakeDataServer::new())))
    }
}

impl CoordinationProvider for FakeDataServers {
    type Assignments = FakeAssignmentsStream;
    type Health = FakeHealthWatch;

    async fn push_shard_assignments(
        &self,
        server: &DataServerIdentity,
    ) -> Result<FakeAssignmentsStream, CoordinatorError> {
        let server = self.get(server);
        server.hang_if_told().await;
        Ok(server.assignments.open(server.failure())?)
    }

    async fn new_term(
        &self,
        server: &DataServerIdentity,
        request: &NewTermRequest,
    ) -> Result<NewTermResponse, CoordinatorError> {
        let server = self.get(server);
        server.take_request(&server.new_term, request).await?;
        Ok(server.new_term.take_answer().await?)
    }

    async fn become_leader(
        &self,
        server: &DataServerIdentity,
        request: &BecomeLeaderRequest,
    ) -> Result<BecomeLeaderResponse, CoordinatorError> {
        let server = self.get(server);
        server.take_request(&server.become_leader, request).await?;
        server.check_features(&request.features_supported)?;
        Ok(server.become_leader.take_answer().await?)
    }

    async fn add_follower(
        &self,
        server: &DataServerIdentity,
        request: &AddFollowerRequest,
    ) -> Result<AddFollowerResponse, CoordinatorError> {
        let server = self.get(server);
        server.take_request(&server.add_follower, request).await?;
        if let Some(features) = request.follower_features.as_option() {
            server.check_features(&features.supported)?;
        }
        Ok(server.add_follower.take_answer().await?)
    }

    async fn get_status(
        &self,
        server: &DataServerIdentity,
        request: &GetStatusRequest,
    ) -> Result<GetStatusResponse, CoordinatorError> {
        let server = self.get(server);
        server.take_request(&server.get_status, request).await?;
        Ok(server.get_status.take_answer().await?)
    }

    async fn delete_shard(
        &self,
        server: &DataServerIdentity,
        request: &DeleteShardRequest,
    ) -> Result<DeleteShardResponse, CoordinatorError> {
        let server = self.get(server);
        server.take_request(&server.delete_shard, request).await?;
        Ok(server.delete_shard.take_answer().await?)
    }

    async fn handshake(
        &self,
        server: &DataServerIdentity,
        request: &HandshakeRequest,
    ) -> Result<HandshakeResponse, CoordinatorError> {
        Ok(self.get(server).take_handshake(request).await?)
    }

    async fn remove_observer(
        &self,
        server: &DataServerIdentity,
        request: &RemoveObserverRequest,
    ) -> Result<RemoveObserverResponse, CoordinatorError> {
        let server = self.get(server);
        server
            .take_request(&server.remove_observer, request)
            .await?;
        Ok(server.remove_observer.take_answer().await?)
    }

    async fn freeze_shard(
        &self,
        server: &DataServerIdentity,
        request: &FreezeShardRequest,
    ) -> Result<FreezeShardResponse, CoordinatorError> {
        let server = self.get(server);
        server.take_request(&server.freeze_shard, request).await?;
        Ok(server.freeze_shard.take_ready_answer()?)
    }

    async fn check_health(
        &self,
        server: &DataServerIdentity,
    ) -> Result<ServingStatus, CoordinatorError> {
        let server = self.get(server);
        server.health.note_check();
        server.hang_if_told().await;
        Ok(server.health.take_check().await?)
    }

    async fn watch_health(
        &self,
        server: &DataServerIdentity,
    ) -> Result<FakeHealthWatch, CoordinatorError> {
        let server = self.get(server);
        server.hang_if_told().await;
        Ok(server.health.watch()?)
    }

    fn close(&self) {}
}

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

//! The services that each port serves on a data slot.

use std::rc::Rc;

use grpc_compio::server::{Routes, SlotContext};
use oxia_dscp::health::HealthService;
use oxia_dscp::slots::Data;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_metrics::grpc::register;
use oxia_proto::services::compat::oxia_client_server as compat;
use oxia_proto::services::health::health_server::{self, HealthServer};
use oxia_proto::services::replication::oxia_coordination_server::{self, OxiaCoordinationServer};
use oxia_proto::services::replication::oxia_log_replication_server::{
    self, OxiaLogReplicationServer,
};
use oxia_proto::services::v1::oxia_client_server as v1;
use oxia_rpc::grpc::MAX_GRPC_FRAME_SIZE;
use roble::Fs;

use super::{ClientService, CoordinationService, ReplicationService};

/// `OxiaClient`, under both of its names, and the health.
pub(crate) fn public_routes<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: &SlotContext<Data<F, R>>,
) -> Routes {
    let service = v1::OxiaClientServer::new(ClientService::new(slot_ctx.clone()))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    // For the clients that know the service by its former name
    let former = compat::OxiaClientServer::new(ClientService::new(slot_ctx.clone()))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    let health = HealthService::new(Rc::clone(slot_ctx.local().assignments()));
    register(v1::SERVICE_NAME);
    register(compat::SERVICE_NAME);
    register(health_server::SERVICE_NAME);
    Routes::new(service)
        .add_service(former)
        .add_service(HealthServer::new(health))
}

/// `OxiaCoordination`, `OxiaLogReplication`, and the health.
pub(crate) fn internal_routes<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: &SlotContext<Data<F, R>>,
) -> Routes {
    let coordination = OxiaCoordinationServer::new(CoordinationService::new(slot_ctx.clone()))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    let replication = OxiaLogReplicationServer::new(ReplicationService::new(slot_ctx.clone()))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    let health = HealthService::new(Rc::clone(slot_ctx.local().assignments()));
    register(oxia_coordination_server::SERVICE_NAME);
    register(oxia_log_replication_server::SERVICE_NAME);
    register(health_server::SERVICE_NAME);
    Routes::new(coordination)
        .add_service(replication)
        .add_service(HealthServer::new(health))
}

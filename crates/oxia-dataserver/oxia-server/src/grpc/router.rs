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

//! The routers of the two ports: the services of each, and what it checks of their calls.

use std::rc::Rc;

use grpc_compio::BoxError;
use grpc_compio::server::{Router, Routes, SlotContext};
use oxia_metrics::grpc::register;
use oxia_proto::services::compat::oxia_client_server as compat;
use oxia_proto::services::health::health_server::{self, HealthServer};
use oxia_proto::services::replication::oxia_coordination_server::{self, OxiaCoordinationServer};
use oxia_proto::services::replication::oxia_log_replication_server::{
    self, OxiaLogReplicationServer,
};
use oxia_proto::services::v1::oxia_client_server as v1;
use oxia_rpc::grpc::MAX_GRPC_FRAME_SIZE;
use oxia_shard::ShardDirector;

use super::GrpcServer;
use super::admission::{AuthorityCheck, InstanceCheck};
use super::method::{opens_shard, route_call};
use super::service::{ClientService, CoordinationService, HealthService, ReplicationService};
use crate::slot::{DataSlot, ShardPlacement};

/// The server of the public port on a data slot. In a standalone server, it
/// waits for the assignments, which come once the shards lead.
pub(crate) async fn public_router<D: ShardDirector + 'static>(
    slot_ctx: SlotContext<DataSlot<D>>,
    server: GrpcServer,
    validate: bool,
    is_standalone: bool,
) -> Result<Router, BoxError> {
    let assignments = Rc::clone(slot_ctx.local().assignments());
    while is_standalone && !assignments.initialized() {
        assignments.changed().await;
    }
    let server = server.build().await?;
    let check = AuthorityCheck {
        assignments,
        validate,
    };
    Ok(server
        .route_by(
            ShardPlacement::new(slot_ctx.clone(), opens_shard),
            route_call,
        )
        .layer(check)
        .add_routes(public_routes(&slot_ctx)))
}

/// The server of the internal port on a data slot.
pub(crate) async fn internal_router<D: ShardDirector + 'static>(
    slot_ctx: SlotContext<DataSlot<D>>,
    server: GrpcServer,
) -> Result<Router, BoxError> {
    let server = server.build().await?;
    let routes = internal_routes(&slot_ctx);
    Ok(server
        .route_by(
            ShardPlacement::new(slot_ctx.clone(), opens_shard),
            route_call,
        )
        .layer(InstanceCheck { slot_ctx })
        .add_routes(routes))
}

/// `OxiaClient`, under both of its names, and the health.
pub(crate) fn public_routes<D: ShardDirector + 'static>(
    slot_ctx: &SlotContext<DataSlot<D>>,
) -> Routes {
    let service = v1::OxiaClientServer::new(ClientService::new(slot_ctx))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    // For the clients that know the service by its former name
    let former = compat::OxiaClientServer::new(ClientService::new(slot_ctx))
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
pub(crate) fn internal_routes<D: ShardDirector + 'static>(
    slot_ctx: &SlotContext<DataSlot<D>>,
) -> Routes {
    let coordination = OxiaCoordinationServer::new(CoordinationService::new(slot_ctx.clone()))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    let replication = OxiaLogReplicationServer::new(ReplicationService::new(slot_ctx))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    let health = HealthService::new(Rc::clone(slot_ctx.local().assignments()));
    register(oxia_coordination_server::SERVICE_NAME);
    register(oxia_log_replication_server::SERVICE_NAME);
    register(health_server::SERVICE_NAME);
    Routes::new(coordination)
        .add_service(replication)
        .add_service(HealthServer::new(health))
}

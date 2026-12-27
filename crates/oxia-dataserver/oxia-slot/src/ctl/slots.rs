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

//! The start of the ctl slot, with its server.

use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use grpc_compio::server::{
    HandlerPanics, Router, Server, ServerBridge, Slot, SlotContext, SlotHandle,
};
use oxia_async::{CancellationToken, Publisher};
use oxia_config::DataServerConfig;
use oxia_metrics::grpc::GoMetrics;
use oxia_proto::services::health::health_server::HealthServer;
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordinationServer;
use oxia_rpc::grpc::MAX_GRPC_FRAME_SIZE;
use oxia_shard::{LeaderCount, ShardDirector};

use super::CtlSlot;
use super::ctl::FsOf;
use super::health::HealthService;
use super::manifest::Manifest;
use super::service::CtlService;
use crate::Bridge;
use crate::assignments::Assignments;
use crate::instance::InstanceCheck;

/// The ctl slot of a server, the only one of its set, before it starts.
pub struct CtlSlots<'a, D: ShardDirector + 'static> {
    ctx: CancellationToken,
    config: DataServerConfig,
    /// One count for each data slot.
    leaders: Arc<[LeaderCount]>,
    assignments: Publisher<Arc<Assignments>>,
    bridge: &'a Bridge<D>,
    /// None if the server has initial shards.
    member: Option<(Manifest<FsOf<D>>, ServerBridge)>,
    health: ServerBridge,
}

impl<'a, D: ShardDirector + 'static> CtlSlots<'a, D> {
    /// The ctl slot of a server in the context `ctx`, which is joined to its data slots by
    /// `bridge`, reads how many `leaders` each has, gives them the `assignments`, and follows the file
    /// of `config`. For a `member` of a cluster, the `MANIFEST` binds the server to its instance, and
    /// the calls for the whole server come from the internal port over the [`ServerBridge`]: a server
    /// that has initial shards has neither. The health checks of the public port come over `health`.
    pub fn new(
        ctx: CancellationToken,
        config: DataServerConfig,
        leaders: Arc<[LeaderCount]>,
        assignments: Publisher<Arc<Assignments>>,
        bridge: &'a Bridge<D>,
        member: Option<(Manifest<FsOf<D>>, ServerBridge)>,
        health: ServerBridge,
    ) -> Self {
        CtlSlots {
            ctx,
            config,
            leaders,
            assignments,
            bridge,
            member,
            health,
        }
    }
}

impl<D: ShardDirector + 'static> fmt::Debug for CtlSlots<'_, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CtlSlots").finish_non_exhaustive()
    }
}

impl<D: ShardDirector + 'static> CtlSlots<'_, D>
where
    Manifest<FsOf<D>>: Send,
{
    /// Starts the thread. Its handle comes at once: it is ready once it says so.
    pub fn bootstrap(self) -> SlotHandle<CtlSlot<D>> {
        let CtlSlots {
            ctx,
            config,
            leaders,
            assignments,
            bridge,
            member,
            health,
        } = self;
        let (manifest, calls) = member.unzip();
        let mut slot = Slot::new("ctl")
            .mailbox(move |_: SlotContext| {
                CtlSlot::new(ctx, &config, leaders, manifest, assignments)
            })
            .bridge(bridge)
            .add_server(move |slot_ctx| serve_health(&slot_ctx, &health));
        if let Some(calls) = calls {
            slot = slot.add_server(move |slot_ctx| serve_calls(slot_ctx, &calls));
        }
        slot.serve()
    }
}

/// The server for the public port on the ctl slot, of `slot_ctx`: only the health checks come over
/// `health`. It is apart from the one for the internal port, so that no client calls what is a
/// coordinator's.
pub(crate) fn serve_health<D: ShardDirector + 'static>(
    slot_ctx: &SlotContext<CtlSlot<D>>,
    health: &ServerBridge,
) -> Router {
    let service = HealthService::new(Rc::clone(slot_ctx.local().assignments()));
    // Without the settings of a connection: a call comes over the bridge as the port took it
    Server::builder()
        // As on a port: a panic stops the slot
        .handler_panics(HandlerPanics::Propagate)
        // The port counts no call that crosses
        .observer(GoMetrics::Server)
        .bridge(health)
        .add_service(HealthServer::new(service))
}

/// The server for the internal port on the ctl slot, of `slot_ctx`. It has no port of its own: it takes
/// the calls that come over the bridge `calls`, whose token the port that accepted them has checked.
pub(crate) fn serve_calls<D: ShardDirector + 'static>(
    slot_ctx: SlotContext<CtlSlot<D>>,
    calls: &ServerBridge,
) -> Router {
    let service = OxiaCoordinationServer::new(CtlService::new(slot_ctx.clone()))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    let health = HealthService::new(Rc::clone(slot_ctx.local().assignments()));
    // As that of the health checks
    Server::builder()
        .handler_panics(HandlerPanics::Propagate)
        .observer(GoMetrics::Server)
        .bridge(calls)
        .layer(InstanceCheck(slot_ctx))
        .add_service(service)
        .add_service(HealthServer::new(health))
}

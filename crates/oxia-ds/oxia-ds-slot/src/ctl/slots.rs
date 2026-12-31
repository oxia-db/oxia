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

//! The start of the ctl slot, with its servers.

use std::fmt;
use std::sync::Arc;

use grpc_compio::server::{HandlerPanics, Server, ServerBridge, Slot, SlotContext, SlotHandle};
use oxia_async::{CancellationToken, Publisher};
use oxia_ds_config::DataServerConfig;
use oxia_ds_shard::{LeaderCount, ShardDirector};
use oxia_metrics::grpc::{GoMetrics, register_metrics};
use oxia_proto::services::health::health_server::{self, HealthServer};
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordinationServer;
use oxia_rpc::grpc::MAX_GRPC_FRAME_SIZE;

use super::CtlSlot;
use super::handler::{CtlService, HealthService};
use super::manifest::Manifest;
use crate::Bridge;
use crate::admission::InstanceControl;
use crate::assignments::Assignments;

/// The ctl slot of a server, the only one of its set, before it starts.
pub struct CtlSlots<'a, D: ShardDirector + 'static> {
    ctx: CancellationToken,
    config: DataServerConfig,
    /// One count for each data slot.
    leaders: Arc<[LeaderCount]>,
    assignments: Publisher<Arc<Assignments>>,
    bridge: &'a Bridge<D>,
    health: ServerBridge,
    /// None if the server has initial shards.
    member: Option<(Manifest<D::Fs>, ServerBridge)>,
}

impl<D: ShardDirector + 'static> fmt::Debug for CtlSlots<'_, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CtlSlots").finish_non_exhaustive()
    }
}

impl<'a, D: ShardDirector + 'static> CtlSlots<'a, D>
where
    Manifest<D::Fs>: Send,
{
    /// The ctl slot of a server in the context `ctx`, which is joined to its data slots by
    /// `bridge`, reads how many `leaders` each has, gives them the `assignments`, and follows the file
    /// of `config`. The health checks of the public port come over `health`. For a `member` of a
    /// cluster, the `MANIFEST` binds the server to its instance, and the calls for the whole server
    /// come from the internal port over the [`ServerBridge`]: a server that has initial shards has
    /// neither.
    pub fn new(
        ctx: CancellationToken,
        config: DataServerConfig,
        leaders: Arc<[LeaderCount]>,
        assignments: Publisher<Arc<Assignments>>,
        bridge: &'a Bridge<D>,
        health: ServerBridge,
        member: Option<(Manifest<D::Fs>, ServerBridge)>,
    ) -> Self {
        CtlSlots {
            ctx,
            config,
            leaders,
            assignments,
            bridge,
            health,
            member,
        }
    }

    /// Starts the thread. Its handle comes at once: it is ready once it says so.
    pub fn bootstrap(self) -> SlotHandle<CtlSlot<D>> {
        let CtlSlots {
            ctx,
            config,
            leaders,
            assignments,
            bridge,
            health,
            member,
        } = self;
        let (manifest, calls) = member.unzip();
        let mut slot = Slot::new("ctl")
            .mailbox(move |_: SlotContext| {
                CtlSlot::new(ctx, &config, leaders, manifest, assignments)
            })
            .bridge(bridge)
            // Of the public port: only the health checks come over its bridge. It is apart from the one of
            // the internal port, so that no client calls what is a coordinator's
            .add_server(move |slot_ctx: SlotContext<CtlSlot<D>>| {
                // Of the health, on both ports, at zero before the first call, as Go's. Those of the
                // coordinator's calls are the data slots', with the rest of their service
                register_metrics(health_server::SERVICE_NAME);
                // Without the settings of a connection: a call comes over the bridge as the port took it
                Server::builder()
                    // As on a port: a panic stops the slot
                    .handler_panics(HandlerPanics::Propagate)
                    // The port counts no call that crosses
                    .observer(GoMetrics::Server)
                    .bridge(&health)
                    .add_service(HealthServer::new(HealthService::new(slot_ctx.local())))
            });
        if let Some(calls) = calls {
            // Of the internal port, which has checked the token of a call that comes over its bridge
            slot = slot.add_server(move |slot_ctx: SlotContext<CtlSlot<D>>| {
                Server::builder()
                    .handler_panics(HandlerPanics::Propagate)
                    .observer(GoMetrics::Server)
                    .bridge(&calls)
                    // A call crosses the bridge before its port runs its interceptors: its instance is
                    // checked here, or nowhere
                    .interceptor(InstanceControl(slot_ctx.clone()))
                    .add_service(
                        OxiaCoordinationServer::new(CtlService::new(slot_ctx.clone()))
                            .max_decoding_message_size(MAX_GRPC_FRAME_SIZE)
                            // The write of the MANIFEST isn't cut halfway as the coordinator goes away
                            .shielded(),
                    )
                    .add_service(HealthServer::new(HealthService::new(slot_ctx.local())))
            });
        }
        slot.serve()
    }
}

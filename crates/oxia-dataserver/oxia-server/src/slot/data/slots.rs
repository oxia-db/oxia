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

//! The start of the data slots, with the servers of the ports.

use std::rc::Rc;

use grpc_compio::BoxError;
use grpc_compio::server::{
    Listener, Routes, Server, ServerBridge, SlotContext, Slots, SlotsHandle,
};
use oxia_async::CancellationToken;
use oxia_shard::Director;
use oxia_shard::replication::ReplicationProvider;
use roble::Fs;

use super::port::{AuthorityCheck, GrpcServer};
use super::routes::{internal_routes, public_routes};
use super::{DataSlot, DataSlotConfig};
use crate::slot::Bridge;
use crate::slot::instance::InstanceCheck;
use crate::slot::route::{ShardPlacement, opens_shard, route_call, route_internal_call};

/// The data slots of a server, before they start.
pub(crate) struct DataSlots<'a, F, R>
where
    F: Fs + Clone + 'static,
    R: ReplicationProvider + 'static,
{
    ctx: CancellationToken,
    config: DataSlotConfig<F, R>,
    bridge: &'a Bridge<Director<F, R>>,
    public: GrpcServer,
    /// None if the server has initial shards.
    internal: Option<(GrpcServer, ServerBridge)>,
}

impl<'a, F, R> DataSlots<'a, F, R>
where
    F: Fs + Clone + Send + Sync + 'static,
    R: ReplicationProvider + 'static,
{
    /// The data slots of a server in the context `ctx`, each of which starts from `config`, is joined
    /// to the ctl slot by `bridge`, and serves the `public` port and the `internal` one, with the
    /// [`ServerBridge`] that takes the calls for the whole server to the ctl slot. Without an
    /// internal port, the server has initial shards: the public one serves once they lead.
    pub(crate) fn new(
        ctx: CancellationToken,
        config: DataSlotConfig<F, R>,
        bridge: &'a Bridge<Director<F, R>>,
        public: GrpcServer,
        internal: Option<(GrpcServer, ServerBridge)>,
    ) -> Self {
        DataSlots {
            ctx,
            config,
            bridge,
            public,
            internal,
        }
    }

    /// Starts the threads, and all that they serve. Their handle comes at once: they are ready once
    /// it says so, which they may need the ctl slot for.
    pub(crate) fn bootstrap(self) -> SlotsHandle<DataSlot<Director<F, R>>> {
        let DataSlots {
            ctx,
            config,
            bridge,
            public,
            internal,
        } = self;
        let has_initial_shards = internal.is_none();
        let validate_authority = config.validate_authority;
        let mut slots = Slots::new("data", config.data_slots.get())
            .mailbox(move |_: SlotContext| DataSlot::new(ctx.clone(), &config))
            .bridge(bridge)
            // A server without a port, ahead of the others: grpc-compio gives a slot as long to close its
            // shards as the calls of its first server get to end: for ever for this one, and not the 5 s of
            // the ports. The acceptor is dropped: nothing can hand it a connection.
            // TODO: remove it once grpc-compio has a time limit for the close of a slot apart from that of
            // its servers.
            .add_server(|_| {
                Server::builder()
                    .listener(Listener::external().0)
                    .add_routes(Routes::default())
            })
            // They close in this order, as Go's
            .add_server(move |slot_ctx: SlotContext<DataSlot<Director<F, R>>>| {
                let server = public.clone();
                async move {
                    let assignments = Rc::clone(slot_ctx.local().assignments());
                    // They come once the initial shards lead: the clients find the server ready
                    while has_initial_shards && !assignments.initialized() {
                        assignments.changed().await;
                    }
                    let server = server.build().await?;
                    let check = AuthorityCheck {
                        assignments,
                        validate: validate_authority,
                    };
                    let placement = ShardPlacement::new(slot_ctx.clone(), opens_shard);
                    Ok::<_, BoxError>(
                        server
                            .route_by(placement, route_call)
                            .layer(check)
                            .add_routes(public_routes(&slot_ctx)),
                    )
                }
            });
        if let Some((internal, calls)) = internal {
            slots = slots.add_server(move |slot_ctx: SlotContext<DataSlot<Director<F, R>>>| {
                let (server, calls) = (internal.clone(), calls.clone());
                async move {
                    let server = server.build().await?;
                    let routes = internal_routes(&slot_ctx);
                    let placement = ShardPlacement::new(slot_ctx.clone(), opens_shard);
                    Ok::<_, BoxError>(
                        server
                            .route_by(placement, route_internal_call)
                            .bridge(&calls)
                            .layer(InstanceCheck(slot_ctx))
                            .add_routes(routes),
                    )
                }
            });
        }
        slots.serve()
    }
}

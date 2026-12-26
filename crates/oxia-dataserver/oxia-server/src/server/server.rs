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

//! A data server on grpc-compio's slots: how it starts, and the handle of the actor that runs
//! it from then on.

use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::pin;
use std::task::Poll;

use grpc_compio::server::{Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle};
use grpc_compio::transport;
use oxia_async::CancellationToken;
use oxia_ctl::manifest::Manifest;
use oxia_rt::{JoinHandle, Runtime};
use oxia_shard::rpc::ReplicationRpc;
use oxia_shard::{Director, ShardDirector};
use roble::Fs;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use super::ServerConfig;
use super::actor::{ServerActor, ServerSlots};
use crate::DataServer;
use crate::error::DataServerError;
use crate::port::{Port, without_port};
use crate::route::{internal_router, public_router};
use crate::slot::{CtlSlot, DataSlot, SlotConfig};

/// A data server, as Go's `Server`: the handle of the task that runs it.
#[derive(Debug)]
pub struct Server {
    public_port: u16,
    internal_port: u16,
    ctx: CancellationToken,
    /// Runs the server, and returns why it failed, if it did. Dropped, it drops the actor, whose
    /// slots then close by themselves.
    actor: JoinHandle<Result<(), DataServerError>>,
}

impl DataServer for Server {
    async fn bootstrap<F, R>(
        config: ServerConfig<F, R>,
        ctx: CancellationToken,
    ) -> Result<Self, DataServerError>
    where
        F: Fs + Clone + Send + Sync + 'static,
        R: ReplicationRpc + 'static,
    {
        let actor = Self::start(config, ctx).await?;
        Ok(Self::new(actor))
    }

    fn public_port(&self) -> u16 {
        self.public_port
    }

    async fn close(self) -> Result<(), DataServerError> {
        self.ctx.cancel();
        self.actor.await
    }
}

impl Server {
    /// Starts the slots of a server with `config`, and returns what runs them in the context `ctx`,
    /// once they serve.
    ///
    /// # Errors
    ///
    /// Those of [`bootstrap`](DataServer::bootstrap). What it started has ended.
    pub(super) async fn start<F, R>(
        config: ServerConfig<F, R>,
        ctx: CancellationToken,
    ) -> Result<ServerActor<Director<F, R>>, DataServerError>
    where
        F: Fs + Clone + Send + Sync + 'static,
        R: ReplicationRpc + 'static,
    {
        let ServerConfig {
            mut config,
            fs,
            rpc,
        } = config;
        let new_rpc = rpc(&config)?;
        config.storage.wal.warn_ignored();
        config.fill_defaults();
        config.validate()?;
        let manifest = Manifest::open(fs.clone(), &config.storage.database.dir).await?;
        // Go configures and binds the internal port first
        let internal = Port::new("internal gRPC", &config.server.internal).await?;
        let public = Port::new("public gRPC", &config.server.public).await?;
        let validate_authority = config.feature_flags.is_authority_validation_enabled();
        let data_slots = config.server.cores().get();

        let (panicked, mut panics) = unbounded_channel();
        let bridge = SlotBridge::<CtlSlot<Director<F, R>>, DataSlot<Director<F, R>>>::new();
        let (assignments, latest) = oxia_async::watch();
        let slot_config = SlotConfig::new(config, fs, new_rpc, latest);
        let data = Slots::new("data", data_slots)
            .mailbox(move |slot_ctx: SlotContext| {
                let (slot, panicked) = (format!("data-{}", slot_ctx.id()), panicked.clone());
                let runtime = Runtime::compio_reporting(move |message| {
                    let _ = panicked.send(DataServerError::Panicked { slot, message });
                });
                DataSlot::new(runtime, &slot_config)
            })
            .bridge(&bridge)
            // Ahead of the ports: the grace of their calls is not for the close of the shards
            .add_server(|_| without_port())
            // They close in this order, as Go's
            .add_server(move |slot_ctx| public_router(slot_ctx, public.clone(), validate_authority))
            .add_server(move |slot_ctx| internal_router(slot_ctx, internal.clone()))
            .serve();
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| CtlSlot::new(data_slots, Some(manifest), assignments))
            .bridge(&bridge)
            .serve();

        let started = wait_started(&data, &ctl, &mut panics).await;
        let mut slots = ServerSlots::new(data, ctl, panics);
        if let Err(error) = started {
            slots.stop().await;
            return Err(error);
        }
        // As Go: some tests wait for this line of a server in a container
        for (name, address) in ["public", "internal"].iter().zip(slots.local_addrs()) {
            tracing::info!(grpc_server = name, bind_address = %address, "Started Grpc server");
        }
        Ok(ServerActor { ctx, slots })
    }

    /// The server that `actor` runs from now on, in a task of its own.
    pub(super) fn new<D: ShardDirector + 'static>(actor: ServerActor<D>) -> Self {
        let addresses = actor.slots.local_addrs();
        let port = |server: usize| addresses.get(server).map_or(0, SocketAddr::port);
        Server {
            public_port: port(0),
            internal_port: port(1),
            ctx: actor.ctx.clone(),
            actor: Runtime::compio().spawn(actor.run()),
        }
    }

    /// The port that the coordinator and the other members call, as Go's `InternalPort`.
    #[must_use]
    pub fn internal_port(&self) -> u16 {
        self.internal_port
    }
}

/// Waits until every slot serves, or until a slot fails, or one of its tasks.
pub(super) async fn wait_started<D: ShardDirector + 'static>(
    data: &SlotsHandle<DataSlot<D>>,
    ctl: &SlotHandle<CtlSlot<D>>,
    panics: &mut UnboundedReceiver<DataServerError>,
) -> Result<(), DataServerError> {
    let mut started = pin!(async { Ok(wait_ready(data, ctl).await?) });
    poll_fn(|cx| {
        if let Poll::Ready(Some(panicked)) = panics.poll_recv(cx) {
            return Poll::Ready(Err(panicked));
        }
        started.as_mut().poll(cx)
    })
    .await
}

/// Waits until every slot serves, or one fails: either set may fail while
/// the other waits for it.
async fn wait_ready<D: ShardDirector + 'static>(
    data: &SlotsHandle<DataSlot<D>>,
    ctl: &SlotHandle<CtlSlot<D>>,
) -> Result<(), transport::Error> {
    let (mut data, mut ctl) = (pin!(data.ready()), pin!(ctl.ready()));
    let (mut data_ready, mut ctl_ready) = (false, false);
    poll_fn(|cx| {
        if !data_ready && let Poll::Ready(ready) = data.as_mut().poll(cx) {
            ready?;
            data_ready = true;
        }
        if !ctl_ready && let Poll::Ready(ready) = ctl.as_mut().poll(cx) {
            ready?;
            ctl_ready = true;
        }
        if data_ready && ctl_ready {
            return Poll::Ready(Ok(()));
        }
        Poll::Pending
    })
    .await
}

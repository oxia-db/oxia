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
use oxia_config::MetricOptions;
use oxia_ctl::manifest::Manifest;
use oxia_metrics::PrometheusMetrics;
use oxia_net::resolve_bind_address;
use oxia_rt::{JoinHandle, Runtime};
use oxia_shard::rpc::ReplicationRpc;
use oxia_shard::{Director, ShardDirector};
use roble::Fs;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::oneshot;

use super::actor::{ServerActor, ServerSlots};
use super::{ServerConfig, StandaloneShards};
use crate::DataServer;
use crate::error::DataServerError;
use crate::port::{Port, without_port};
use crate::route::{internal_router, public_router};
use crate::slot::{CtlSlot, DataSlot, SlotConfig, ToCtl};

/// A data server, as Go's `Server`, or its `Standalone`: the handle of the task that runs it.
#[derive(Debug)]
pub struct Server {
    public_port: u16,
    internal_port: u16,
    metrics_port: Option<u16>,
    ctx: CancellationToken,
    /// Runs the server, and returns why it failed, if it did. Dropped, it drops the actor, whose
    /// slots then close by themselves.
    actor: JoinHandle<Result<(), DataServerError>>,
}

impl DataServer for Server {
    async fn bootstrap<F, R>(
        ctx: CancellationToken,
        config: ServerConfig<F, R>,
    ) -> Result<Self, DataServerError>
    where
        F: Fs + Clone + Send + Sync + 'static,
        R: ReplicationRpc + 'static,
    {
        let actor = Self::start(ctx, config).await?;
        Ok(Self::new(actor))
    }

    fn public_port(&self) -> u16 {
        self.public_port
    }

    fn metrics_port(&self) -> Option<u16> {
        self.metrics_port
    }

    async fn close(self) -> Result<(), DataServerError> {
        self.ctx.cancel();
        self.actor.await
    }
}

impl Server {
    /// Starts the slots of a server with `config`, and its metrics if they are enabled, and returns
    /// what runs them in the context `ctx`, once they serve.
    ///
    /// # Errors
    ///
    /// Those of [`bootstrap`](DataServer::bootstrap). What it started has ended.
    pub(super) async fn start<F, R>(
        ctx: CancellationToken,
        config: ServerConfig<F, R>,
    ) -> Result<ServerActor<Director<F, R>>, DataServerError>
    where
        F: Fs + Clone + Send + Sync + 'static,
        R: ReplicationRpc + 'static,
    {
        let ServerConfig {
            mut config,
            changes,
            fs,
            rpc,
            standalone,
        } = config;
        if let Some(shards) = &standalone {
            tracing::info!(options = ?config, ?shards, "Starting Oxia standalone");
        }
        let new_rpc = rpc(&config)?;
        config.storage.wal.warn_ignored();
        config.fill_defaults();
        config.validate()?;
        // Go configures and binds the internal port first
        let (manifest, internal) = if standalone.is_some() {
            (None, None)
        } else {
            let manifest = Manifest::open(fs.clone(), &config.storage.database.dir).await?;
            let internal = Port::new("internal gRPC", &config.server.internal).await?;
            (Some(manifest), Some(internal))
        };
        let public = Port::new("public gRPC", &config.server.public).await?;
        let validate_authority = config.feature_flags.is_authority_validation_enabled();
        let metric_options = config.observability.metric.clone();
        let data_slots = config.server.cores().get();

        let (panicked, mut panics) = unbounded_channel();
        let bridge = SlotBridge::<CtlSlot<Director<F, R>>, DataSlot<Director<F, R>>>::new();
        let (assignments, latest) = oxia_async::watch();
        let slot_config = SlotConfig::new(config, fs, new_rpc, latest);
        let mut data = Slots::new("data", data_slots)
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
            .add_server(move |slot_ctx| {
                let port = public.clone();
                public_router(slot_ctx, port, validate_authority, standalone.is_some())
            });
        if let Some(internal) = internal {
            data = data.add_server(move |slot_ctx| internal_router(slot_ctx, internal.clone()));
        }
        let data = data.serve();
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| CtlSlot::new(data_slots, manifest, assignments))
            .bridge(&bridge)
            .serve();

        let started = wait_started(&data, &ctl, &mut panics, standalone).await;
        let mut slots = ServerSlots::new(data, ctl, panics);
        let metrics = match started {
            Ok(()) => start_metrics(&metric_options).await,
            Err(error) => Err(error),
        };
        let metrics = match metrics {
            Ok(metrics) => metrics,
            Err(error) => {
                slots.stop().await;
                return Err(error);
            }
        };
        // As Go: some tests wait for this line of a server in a container
        for (name, address) in ["public", "internal"].iter().zip(slots.local_addrs()) {
            tracing::info!(grpc_server = name, bind_address = %address, "Started Grpc server");
        }
        Ok(ServerActor {
            ctx,
            slots,
            metrics,
            changes,
        })
    }

    /// The server that `actor` runs from now on, in a task of its own.
    pub(super) fn new<D: ShardDirector + 'static>(actor: ServerActor<D>) -> Self {
        let addresses = actor.slots.local_addrs();
        let port = |server: usize| addresses.get(server).map_or(0, SocketAddr::port);
        Server {
            public_port: port(0),
            internal_port: port(1),
            metrics_port: actor.metrics.as_ref().map(PrometheusMetrics::port),
            ctx: actor.ctx.clone(),
            actor: Runtime::compio().spawn(actor.run()),
        }
    }

    /// The port that the coordinator and the other members call, as Go's `InternalPort`, or 0 for
    /// a [standalone](ServerConfig::standalone) server, which has none.
    #[must_use]
    pub fn internal_port(&self) -> u16 {
        self.internal_port
    }
}

/// Waits until every slot serves, and the `standalone` shards lead, if there
/// are any, or until a slot fails, or one of its tasks.
pub(super) async fn wait_started<D: ShardDirector + 'static>(
    data: &SlotsHandle<DataSlot<D>>,
    ctl: &SlotHandle<CtlSlot<D>>,
    panics: &mut UnboundedReceiver<DataServerError>,
    standalone: Option<StandaloneShards>,
) -> Result<(), DataServerError> {
    let mut started = pin!(async {
        if let Some(shards) = standalone {
            lead_standalone(ctl, shards).await?;
        }
        Ok(wait_ready(data, ctl).await?)
    });
    poll_fn(|cx| {
        if let Poll::Ready(Some(panicked)) = panics.poll_recv(cx) {
            return Poll::Ready(Err(panicked));
        }
        started.as_mut().poll(cx)
    })
    .await
}

/// Has the data slots of a standalone server lead `shards`, before the public
/// port serves.
async fn lead_standalone<D: ShardDirector + 'static>(
    ctl: &SlotHandle<CtlSlot<D>>,
    shards: StandaloneShards,
) -> Result<(), DataServerError> {
    let (reply, led) = oneshot::channel();
    // Fails, as the answer then does, if the ctl slot has stopped
    let _ = ctl.mailbox().mail(ToCtl::Lead { shards, reply }).await;
    match led.await {
        // Of a slot that stopped, the wait for the slots says why
        Ok(Err(DataServerError::Stopped)) | Err(_) => Ok(()),
        Ok(led) => led,
    }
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

/// The server of the metrics of `options`, unless they are disabled.
async fn start_metrics(
    options: &MetricOptions,
) -> Result<Option<PrometheusMetrics>, DataServerError> {
    if !options.is_enabled() {
        return Ok(None);
    }
    let tls = options.tls.try_into_server_tls_conf()?;
    let bind_address = &options.bind_address;
    let address = resolve_bind_address(bind_address).await;
    let address = address.map_err(DataServerError::bind("metrics", bind_address))?;
    Ok(Some(PrometheusMetrics::start(address, tls).await?))
}

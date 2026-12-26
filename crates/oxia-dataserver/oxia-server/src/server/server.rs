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

//! A data server on grpc-compio's slots, from its start to its close.

use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};
use std::time::Duration;

use grpc_compio::server::{Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle};
use grpc_compio::transport;
use oxia_config::MetricOptions;
use oxia_ctl::manifest::Manifest;
use oxia_logging::reconfigure_logger;
use oxia_metrics::PrometheusMetrics;
use oxia_rt::{JoinHandle, Runtime};
use oxia_shard::rpc::{ReplicationRpc, ReplicationRpcProvider};
use oxia_shard::{Director, ShardDirector};
use roble::{FileFs, Fs};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::{oneshot, watch};

use super::{ServerConfig, StandaloneShards};
use crate::DataServer;
use crate::config::Config;
use crate::error::DataServerError;
use crate::port::{Port, resolve};
use crate::route::{internal_router, public_router};
use crate::slot::{CtlSlot, DataSlot, SlotConfig, ToCtl};

/// A data server, as Go's `Server`, or its `Standalone`: its data slots, its ctl slot, and the
/// server of the metrics.
#[derive(Debug)]
pub struct Server<F: Fs + 'static = FileFs, R: ReplicationRpc + 'static = ReplicationRpcProvider> {
    /// The data slots, until they end.
    data: Option<SlotsHandle<DataSlot<Director<F, R>>>>,
    /// The ctl slot, until it ends.
    pub(super) ctl: Option<SlotHandle<CtlSlot<Director<F, R>>>>,
    /// The first panic of a task of each data slot.
    panics: UnboundedReceiver<DataServerError>,
    /// Why the server stopped by itself, until someone hears it.
    pub(super) stopped: Option<DataServerError>,
    public_port: u16,
    internal_port: u16,
    metrics: Option<PrometheusMetrics>,
    /// Applies the changes of the configuration.
    config_watch: Option<JoinHandle<()>>,
}

impl<F, R> DataServer for Server<F, R>
where
    F: Fs + Clone + Send + Sync + 'static,
    R: ReplicationRpc + 'static,
{
    type Config = ServerConfig<F, R>;

    async fn bootstrap(config: ServerConfig<F, R>) -> Result<Self, DataServerError> {
        let ServerConfig {
            mut config,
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
        let ports = data.local_addrs();
        let port = |server: usize| ports.get(server).map_or(0, SocketAddr::port);
        let mut server = Server {
            public_port: port(0),
            internal_port: port(1),
            data: Some(data),
            ctl: Some(ctl),
            panics,
            stopped: None,
            metrics: None,
            config_watch: None,
        };
        let metrics = match started {
            Ok(()) => start_metrics(&metric_options).await,
            Err(error) => Err(error),
        };
        match metrics {
            Ok(metrics) => server.metrics = metrics,
            Err(error) => {
                server.stop().await;
                return Err(error);
            }
        }
        // As Go: some tests wait for this line of a server in a container
        for (name, address) in ["public", "internal"].iter().zip(&ports) {
            tracing::info!(grpc_server = name, bind_address = %address, "Started Grpc server");
        }
        Ok(server)
    }

    fn public_port(&self) -> u16 {
        self.public_port
    }

    fn metrics_port(&self) -> Option<u16> {
        self.metrics.as_ref().map(PrometheusMetrics::port)
    }

    async fn wait_failed(&mut self) -> DataServerError {
        if self.stopped.is_none() {
            let error = poll_fn(|cx| self.poll_failed(cx)).await;
            tracing::error!(%error, "The data server stopped");
            self.stopped = Some(error);
        }
        self.stop().await;
        self.stopped.take().expect("set above")
    }

    async fn close(mut self) -> Result<(), DataServerError> {
        // First, as Go
        drop(self.config_watch.take());
        self.shut_down(None);
        let ended = self.wait_ended().await.map_err(DataServerError::from);
        if let Some(metrics) = self.metrics.take() {
            metrics.close().await;
        }
        let panicked = self.panics.try_recv().ok();
        self.stopped.take().or(panicked).map_or(ended, Err)
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Server<F, R> {
    /// The port that the coordinator and the other members call, as Go's `InternalPort`, or 0 for
    /// a [standalone](ServerConfig::standalone) server, which has none.
    #[must_use]
    pub fn internal_port(&self) -> u16 {
        self.internal_port
    }

    /// Applies the changes of the configuration that `config` holds, as Go's
    /// `NewWithOptionsWatch`, that the server can while it runs: the level of
    /// the logs. The others apply once it starts again. It must be called on a
    /// runtime of compio's.
    pub fn watch_config(&mut self, config: watch::Receiver<Config>) {
        self.config_watch = Some(Runtime::compio().spawn(apply_changes(config)));
    }

    fn poll_failed(&mut self, cx: &mut Context<'_>) -> Poll<DataServerError> {
        // First: it says more than the slot that stops for it
        if let Poll::Ready(Some(panicked)) = self.panics.poll_recv(cx) {
            return Poll::Ready(panicked);
        }
        match self.poll_ended(cx) {
            Ok(false) => Poll::Pending,
            Ok(true) => Poll::Ready(DataServerError::Stopped),
            Err(error) => Poll::Ready(error.into()),
        }
    }

    /// Whether both sets of slots have ended, or the error that one ended
    /// with.
    fn poll_ended(&mut self, cx: &mut Context<'_>) -> Result<bool, transport::Error> {
        // A handle says once that its slots have ended, and goes then
        if let Some(data) = &mut self.data
            && let Poll::Ready(ended) = Pin::new(data).poll(cx)
        {
            self.data = None;
            ended?;
        }
        if let Some(ctl) = &mut self.ctl
            && let Poll::Ready(ended) = Pin::new(ctl).poll(cx)
        {
            self.ctl = None;
            ended?;
        }
        Ok(self.data.is_none() && self.ctl.is_none())
    }

    /// Waits until both sets of slots have ended, and returns the first error.
    async fn wait_ended(&mut self) -> Result<(), transport::Error> {
        let mut first = Ok(());
        poll_fn(|cx| {
            loop {
                match self.poll_ended(cx) {
                    Ok(true) => return Poll::Ready(()),
                    Ok(false) => return Poll::Pending,
                    Err(error) => first = std::mem::replace(&mut first, Ok(())).and(Err(error)),
                }
            }
        })
        .await;
        first
    }

    /// Stops every slot at once, and waits for them.
    async fn stop(&mut self) {
        self.shut_down(Some(Duration::ZERO));
        let _ = self.wait_ended().await;
        if let Some(metrics) = self.metrics.take() {
            metrics.close().await;
        }
    }

    /// Has the slots left stop, their calls after `grace` at most.
    fn shut_down(&self, grace: Option<Duration>) {
        self.data.iter().for_each(|data| match grace {
            Some(grace) => data.shutdown_with_grace(grace),
            None => data.shutdown(),
        });
        self.ctl.iter().for_each(|ctl| match grace {
            Some(grace) => ctl.shutdown_with_grace(grace),
            None => ctl.shutdown(),
        });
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
    let address = resolve("metrics", &options.bind_address).await?;
    Ok(Some(PrometheusMetrics::start(address, tls).await?))
}

/// Applies the changes of `config` that a server can while it runs, as Go's
/// `backgroundHandleConfChange`, until no more can come.
async fn apply_changes(mut config: watch::Receiver<Config>) {
    while config.changed().await.is_ok() {
        let log = config.borrow_and_update().observability.log.clone();
        tracing::info!("configuration options has changed. processing the dynamic updates.");
        if reconfigure_logger(&log) {
            tracing::info!(options = ?log, "reconfigured log options");
        }
    }
}

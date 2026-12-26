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

//! A data server on grpc-compio's slots: what it starts from, and its life.

use std::fmt;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use crate::slot::{CtlSlot, Data, ToCtl};
use grpc_compio::server::{Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle};
use grpc_compio::transport;
use oxia_config::MetricOptions;
use oxia_ctl::manifest::Manifest;
use oxia_logging::reconfigure_logger;
use oxia_metrics::PrometheusMetrics;
use oxia_proto::replication::KeySortingType;
use oxia_rt::{JoinHandle, Runtime};
use oxia_shard::rpc::{ReplicationRpc, ReplicationRpcProvider};
use oxia_tls::TlsError;
use roble::{FileFs, Fs};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::{oneshot, watch};

use super::DataServer;
use crate::error::DataServerError;
use crate::grpc::{Port, resolve};
use crate::option::Options;
use crate::route::{internal_router, public_router};
use crate::slot::{NewRpc, SlotFactory};

/// What a [`Server`] starts from: its options, where its files are, and how its leaders call
/// their followers.
pub struct ServerConfig<F: Fs = FileFs, R = ReplicationRpcProvider> {
    options: Options,
    fs: F,
    rpc: RpcOfOptions<R>,
    /// The shards that the server leads by itself, without a coordinator.
    standalone: Option<StandaloneShards>,
}

/// The shards of a standalone server, which leads them from the start.
#[derive(Debug, Clone, Copy)]
pub struct StandaloneShards {
    /// How many shards, from shard 0: 0 is taken as 1, as Go does.
    pub count: u32,
    /// How their keys sort. The shards created before keep their own.
    pub key_sorting: KeySortingType,
    /// Whether they keep the notifications of their changes for the clients.
    pub notifications_enabled: bool,
}

/// Makes the [`NewRpc`] of a server from its options, whose TLS it may refuse.
type RpcOfOptions<R> = Box<dyn FnOnce(&Options) -> Result<NewRpc<R>, TlsError> + Send>;

impl ServerConfig {
    /// A member of a cluster, as Go's `New`, whose coordinator gives it its shards.
    #[must_use]
    pub fn new(options: Options) -> Self {
        Self::on(options, FileFs)
    }

    /// A server that serves the clients without a coordinator, as Go's `NewStandalone`, for
    /// development and tests: it leads `shards`, all those of the namespace `default`, with a
    /// replication factor of one, and tells the clients that the authority they connected to
    /// leads them.
    ///
    /// They lead before it serves: once a client connects, the server is ready. A shard that
    /// can't be opened or refuses to lead fails the start with [`DataServerError::Lead`], such as
    /// one whose log is corrupted, one that has enabled a feature that this binary doesn't
    /// support, or one at the last term.
    ///
    /// It has no `MANIFEST` and no internal port, and ignores the options of that port, of the
    /// replication and of the scheduler.
    #[must_use]
    pub fn standalone(mut options: Options, shards: StandaloneShards) -> Self {
        // Its shards have no checksums of their databases
        options.scheduler.checksum.interval = oxia_config::Duration::from_secs(-1);
        let new_rpc = |_: &Runtime, _: Box<dyn Fn() -> String>| {
            ReplicationRpcProvider::new(None, String::new)
        };
        ServerConfig {
            standalone: Some(shards),
            ..Self::with_rpc(options, FileFs, new_rpc)
        }
    }
}

impl<F: Fs> ServerConfig<F> {
    /// As [`new`](ServerConfig::new), with the `MANIFEST`, the databases and the logs on `fs`,
    /// such as the disk of a simulation.
    #[must_use]
    pub fn on(options: Options, fs: F) -> Self {
        let rpc = |options: &Options| {
            let tls = options.replication.tls.try_into_client_tls_conf()?;
            let new_rpc = move |_: &Runtime, instance_id: Box<dyn Fn() -> String>| {
                ReplicationRpcProvider::new(tls.clone(), instance_id)
            };
            Ok(Box::new(new_rpc) as NewRpc<_>)
        };
        ServerConfig {
            options,
            fs,
            rpc: Box::new(rpc),
            standalone: None,
        }
    }
}

impl<F: Fs, R: 'static> ServerConfig<F, R> {
    /// As [`on`](ServerConfig::on), with the calls of the leaders to their followers through the
    /// provider that `new_rpc` makes on each data slot, as Go's `NewWithGrpcProvider` takes its
    /// `ReplicationRpcProvider`: from the slot's runtime, for the tasks of the provider, and a
    /// function that gives the id of the instance that the server is bound to, empty until the
    /// slot knows it. The server closes each provider last.
    #[must_use]
    pub fn with_rpc(
        options: Options,
        fs: F,
        new_rpc: impl Fn(&Runtime, Box<dyn Fn() -> String>) -> Rc<R> + Send + Sync + 'static,
    ) -> Self {
        ServerConfig {
            options,
            fs,
            rpc: Box::new(|_| Ok(Box::new(new_rpc))),
            standalone: None,
        }
    }
}

impl<F: Fs, R> fmt::Debug for ServerConfig<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerConfig")
            .field("options", &self.options)
            .field("standalone", &self.standalone)
            .finish_non_exhaustive()
    }
}

/// A data server, as Go's `Server`, or its `Standalone`: its data slots, its ctl slot, and the
/// server of the metrics.
#[derive(Debug)]
pub struct Server<F: Fs + 'static = FileFs, R: ReplicationRpc + 'static = ReplicationRpcProvider> {
    /// The data slots, until they end.
    data: Option<SlotsHandle<Data<F, R>>>,
    /// The ctl slot, until it ends.
    pub(super) ctl: Option<SlotHandle<CtlSlot<F, R>>>,
    /// The first panic of a task of each data slot.
    panics: UnboundedReceiver<DataServerError>,
    /// Why the server stopped by itself, until someone hears it.
    pub(super) stopped: Option<DataServerError>,
    public_port: u16,
    internal_port: u16,
    metrics: Option<PrometheusMetrics>,
    /// Applies the changes of the options.
    options: Option<JoinHandle<()>>,
}

impl<F, R> DataServer for Server<F, R>
where
    F: Fs + Clone + Send + Sync + 'static,
    R: ReplicationRpc + 'static,
{
    type Config = ServerConfig<F, R>;

    async fn bootstrap(config: ServerConfig<F, R>) -> Result<Self, DataServerError> {
        let ServerConfig {
            mut options,
            fs,
            rpc,
            standalone,
        } = config;
        if let Some(shards) = &standalone {
            tracing::info!(?options, ?shards, "Starting Oxia standalone");
        }
        let new_rpc = rpc(&options)?;
        options.storage.wal.warn_ignored();
        options.fill_defaults();
        options.validate()?;
        // Go configures and binds the internal port first
        let (manifest, internal) = if standalone.is_some() {
            (None, None)
        } else {
            let manifest = Manifest::open(fs.clone(), &options.storage.database.dir).await?;
            let internal = Port::new("internal gRPC", &options.server.internal).await?;
            (Some(manifest), Some(internal))
        };
        let public = Port::new("public gRPC", &options.server.public).await?;
        let validate_authority = options.feature_flags.is_authority_validation_enabled();
        let metric_options = options.observability.metric.clone();
        let data_slots = options.server.cores().get();

        let (panicked, mut panics) = unbounded_channel();
        let bridge = SlotBridge::<CtlSlot<F, R>, Data<F, R>>::new();
        let (assignments, latest) = oxia_async::watch();
        let slots = SlotFactory::new(options, fs, new_rpc, latest);
        let mut data = Slots::new("data", data_slots)
            .mailbox(move |slot_ctx: SlotContext| {
                let (slot, panicked) = (format!("data-{}", slot_ctx.id()), panicked.clone());
                slots.build(Runtime::compio_reporting(move |message| {
                    let _ = panicked.send(DataServerError::Panicked { slot, message });
                }))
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
            .mailbox(move |_: SlotContext| CtlSlot::<F, R>::new(data_slots, manifest, assignments))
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
            options: None,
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
        drop(self.options.take());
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

    /// Applies the changes of the options that `options` holds, as Go's
    /// `NewWithOptionsWatch`, that the server can while it runs: the level of
    /// the logs. The others apply once it starts again. It must be called on a
    /// runtime of compio's.
    pub fn watch_options(&mut self, options: watch::Receiver<Options>) {
        self.options = Some(Runtime::compio().spawn(apply_changes(options)));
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
async fn wait_started<F: Fs + 'static, R: ReplicationRpc + 'static>(
    data: &SlotsHandle<Data<F, R>>,
    ctl: &SlotHandle<CtlSlot<F, R>>,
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
async fn lead_standalone<F: Fs + 'static, R: ReplicationRpc + 'static>(
    ctl: &SlotHandle<CtlSlot<F, R>>,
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
async fn wait_ready<F: Fs + 'static, R: ReplicationRpc + 'static>(
    data: &SlotsHandle<Data<F, R>>,
    ctl: &SlotHandle<CtlSlot<F, R>>,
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

/// Applies the changes of `options` that a server can while it runs, as Go's
/// `backgroundHandleConfChange`, until no more can come.
async fn apply_changes(mut options: watch::Receiver<Options>) {
    while options.changed().await.is_ok() {
        let log = options.borrow_and_update().observability.log.clone();
        tracing::info!("configuration options has changed. processing the dynamic updates.");
        if reconfigure_logger(&log) {
            tracing::info!(options = ?log, "reconfigured log options");
        }
    }
}

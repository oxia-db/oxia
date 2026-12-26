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

//! The data server ([architecture](../../../../docs/rust/2-architecture.md) §2): what it starts from,
//! how it starts, and how it closes.
//!
//! It starts two sets of slots, threads of grpc-compio's, joined by a bridge: the data slots
//! ([`DataSlot`](crate::slot::DataSlot)), which run the shards and serve the ports, and
//! the ctl slot ([`CtlSlot`](crate::slot::CtlSlot)).

use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;

use grpc_compio::server::{Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle};
use oxia_async::CancellationToken;
use oxia_ctl::manifest::Manifest;
use oxia_lifecycle::Lifecycle;
use oxia_metrics::PrometheusMetrics;
use oxia_net::resolve_bind_address;
use oxia_rt::spawn;
use oxia_shard::rpc::{ReplicationRpc, ReplicationRpcProvider};
use oxia_shard::{Director, ShardDirector};
use oxia_tls::{TlsError, TlsOptions};
use roble::{FileFs, Fs};
use tokio::sync::oneshot;

use crate::config::{Config, DataServerConfig, StandaloneShards};
use crate::error::DataServerError;
use crate::grpc::{GrpcServer, server_without_port};
use crate::route::{internal_router, public_router};
use crate::slot::{CtlSlot, DataSlot, NewRpc, SlotConfig, ToCtl};

#[cfg(test)]
#[path = "test/dataserver/mod.rs"]
mod tests;

/// A data server, as Go's `Server`, or its `Standalone`: a member of a cluster, or a server that
/// leads every shard itself.
///
/// It is made in a context, from its configuration, where its files are, and how its leaders call
/// their followers. Nothing runs until its [`bootstrap`](Lifecycle::bootstrap). Dropped once it has
/// started, it closes too, which nothing waits for.
#[must_use = "a server runs nothing until its bootstrap, and closes once dropped"]
pub struct DataServer<F = FileFs, R = ReplicationRpcProvider>
where
    F: Fs + Clone + 'static,
    R: ReplicationRpc + 'static,
{
    /// Cancelled by the host, or by the slots of the server as they end.
    ctx: CancellationToken,
    config: DataServerConfig,
    fs: F,
    rpc: RpcOfConfig<R>,
    /// The shards that the server leads by itself, without a coordinator.
    standalone: Option<StandaloneShards>,
    /// None until the server has started.
    running: Option<Running<Director<F, R>>>,
}

/// What a server that has started has.
struct Running<D: ShardDirector + 'static> {
    public_port: Option<u16>,
    internal_port: Option<u16>,
    /// Dropped, they close by themselves.
    data: SlotsHandle<DataSlot<D>>,
    ctl: SlotHandle<CtlSlot<D>>,
    metrics: Option<PrometheusMetrics>,
}

/// Makes the [`NewRpc`] of a server from its configuration, whose TLS it may refuse.
type RpcOfConfig<R> = Box<dyn Fn(&Config) -> Result<NewRpc<R>, TlsError> + Send>;

impl DataServer {
    /// A member of a cluster, as Go's `New`, whose coordinator gives it its shards, unless it is
    /// [`standalone`](Self::standalone). Its files are on the disk.
    ///
    /// The `config` is a [`Config`], which never changes, or a [`DataServerConfig`] of a file: the
    /// server watches it once it has started, and applies what it can of each version, the level of
    /// the logs.
    ///
    /// The context goes both ways. The host cancels `ctx` to have the server close, or stop its
    /// start. The server cancels it as it ends, as when it fails. So each has one of its own.
    pub fn new(ctx: CancellationToken, config: impl Into<DataServerConfig>) -> Self {
        let rpc = |config: &Config| {
            let tls = config.replication.tls.try_into_client_tls_conf()?;
            let new_rpc = move |instance_id: Box<dyn Fn() -> String>| {
                ReplicationRpcProvider::new(tls.clone(), instance_id)
            };
            Ok(Arc::new(new_rpc) as NewRpc<_>)
        };
        DataServer {
            ctx,
            config: config.into(),
            fs: FileFs,
            rpc: Box::new(rpc),
            standalone: None,
            running: None,
        }
    }
}

impl<F: Fs + Clone + 'static, R: ReplicationRpc + 'static> DataServer<F, R> {
    /// Puts the `MANIFEST`, the databases and the logs on `fs`, such as the disk of a simulation.
    pub fn fs<G: Fs + Clone + 'static>(self, fs: G) -> DataServer<G, R> {
        DataServer {
            ctx: self.ctx,
            config: self.config,
            fs,
            rpc: self.rpc,
            standalone: self.standalone,
            running: None,
        }
    }

    /// Has the leaders call their followers through the provider that `new_rpc` makes on each data
    /// slot, as Go's `NewWithGrpcProvider` takes its `ReplicationRpcProvider`: from a function that
    /// gives the id of the instance that the server is bound to, empty until the slot knows it. The
    /// server closes each provider once the shards of its slot are.
    pub fn rpc<S: ReplicationRpc + 'static>(
        self,
        new_rpc: impl Fn(Box<dyn Fn() -> String>) -> Rc<S> + Send + Sync + 'static,
    ) -> DataServer<F, S> {
        let new_rpc = Arc::new(new_rpc);
        DataServer {
            ctx: self.ctx,
            config: self.config,
            fs: self.fs,
            rpc: Box::new(move |_| Ok(Arc::clone(&new_rpc) as NewRpc<S>)),
            standalone: self.standalone,
            running: None,
        }
    }

    /// Has the server serve the clients without a coordinator, as Go's `NewStandalone`, for
    /// development and tests: it leads `shards`, all those of the namespace `default`, with a
    /// replication factor of one, and tells the clients that the authority they connected to
    /// leads them.
    ///
    /// They lead before it serves: once a client connects, the server is ready. A shard that
    /// can't be opened or refuses to lead fails the start with [`DataServerError::Lead`], such as
    /// one whose log is corrupted, one that has enabled a feature that this binary doesn't support,
    /// or one at the last term.
    ///
    /// It has no `MANIFEST` and no internal port, and ignores the configuration of that port, of
    /// the replication and of the scheduler.
    pub fn standalone(self, shards: StandaloneShards) -> Self {
        DataServer {
            standalone: Some(shards),
            ..self
        }
    }

    /// The port that the clients call, as Go's `PublicPort`, once the server has started.
    #[must_use]
    pub fn public_port(&self) -> Option<u16> {
        self.running.as_ref()?.public_port
    }

    /// The port that the coordinator and the other members call, as Go's `InternalPort`, once the
    /// server has started. A [standalone](Self::standalone) one has none.
    #[must_use]
    pub fn internal_port(&self) -> Option<u16> {
        self.running.as_ref()?.internal_port
    }

    /// The port that the metrics are served on, if they are, once the server has started.
    #[must_use]
    pub fn metrics_port(&self) -> Option<u16> {
        let metrics = self.running.as_ref()?.metrics.as_ref();
        metrics.map(PrometheusMetrics::port)
    }
}

impl<F, R> Lifecycle for DataServer<F, R>
where
    F: Fs + Clone + Send + Sync + 'static,
    R: ReplicationRpc + 'static,
{
    type Error = DataServerError;

    /// Starts the server, and waits until it is ready, or until its context is cancelled. It is
    /// ready once every slot serves, and the metrics if they are enabled. It must be called on a
    /// runtime of compio's, which the server needs until it has ended.
    ///
    /// The caller then waits for the context, and [closes](Self::close) the server,
    /// which doesn't close by itself. The context ends for whoever cancels it, and if the server
    /// fails: a slot that ends, as when a port can accept no more, cancels it, and the close says
    /// why. The other slots go on until that close.
    ///
    /// A panic is a bug, which may leave a shard half-updated: a binary should end on it, wherever
    /// it comes, as `oxia-rs` does with `oxia_panic::exit_on_panic`. The server doesn't choose that
    /// for whoever embeds it, whose process would end. Without it, the panic of a task goes
    /// unnoticed, and its slot goes on.
    ///
    /// # Errors
    ///
    /// - [`DataServerError::Cancelled`]: the context was cancelled first. Before the start, nothing
    ///   starts. During it, what had started has closed, as `close` does it. A slot that failed
    ///   meanwhile counts first.
    /// - Any other: the configuration is refused; the `MANIFEST` can't be opened, the TLS or the
    ///   authentication of a port can't be configured, a port can't be bound, that of the
    ///   metrics too, or a slot fails as it starts.
    ///
    /// What the server started has then ended, and its ports are free. Its context may be cancelled:
    /// another start takes a new one.
    async fn bootstrap(mut self) -> Result<Self, DataServerError> {
        if self.running.is_some() {
            return Ok(self);
        }
        let (ctx, standalone) = (&self.ctx, self.standalone);
        let (mut config, fs) = (self.config.config().clone(), self.fs.clone());
        if ctx.is_cancelled() {
            return Err(DataServerError::Cancelled);
        }
        if let Some(shards) = &standalone {
            // Its shards have no checksums of their databases, and no followers to call
            config.scheduler.checksum.interval = oxia_config::Duration::from_secs(-1);
            config.replication.tls = TlsOptions::default();
            tracing::info!(options = ?config, ?shards, "Starting Oxia standalone");
        }
        let new_rpc = (self.rpc)(&config)?;
        config.storage.wal.warn_ignored();
        config.fill_defaults();
        config.validate()?;
        // The look-up of the host of an address may take long
        let opening = async {
            // Go configures and binds the internal port first
            let (manifest, internal) = if standalone.is_some() {
                (None, None)
            } else {
                let manifest = Manifest::open(fs.clone(), &config.storage.database.dir).await?;
                let internal = GrpcServer::new("internal gRPC", &config.server.internal).await?;
                (Some(manifest), Some(internal))
            };
            let public = GrpcServer::new("public gRPC", &config.server.public).await?;
            Ok::<_, DataServerError>((manifest, internal, public))
        };
        let opened = ctx.run_until_cancelled(opening).await;
        let (manifest, internal, public) = opened.ok_or(DataServerError::Cancelled)??;
        let validate_authority = config.feature_flags.is_authority_validation_enabled();
        let metric_options = config.observability.metric.clone();
        let data_slots = config.server.cores().get();

        let bridge = SlotBridge::<CtlSlot<Director<F, R>>, DataSlot<Director<F, R>>>::new();
        let (assignments, latest) = oxia_async::watch();
        let slot_config = SlotConfig::new(config, fs, new_rpc, latest);
        let (data_ctx, ctl_ctx) = (ctx.clone(), ctx.clone());
        let mut data = Slots::new("data", data_slots)
            .mailbox(move |_: SlotContext| DataSlot::new(data_ctx.clone(), &slot_config))
            .bridge(&bridge)
            // Ahead of the ports: the grace of their calls is not for the close of the shards
            .add_server(|_| server_without_port())
            // They close in this order, as Go's
            .add_server(move |slot_ctx| {
                let server = public.clone();
                public_router(slot_ctx, server, validate_authority, standalone.is_some())
            });
        if let Some(internal) = internal {
            data = data.add_server(move |slot_ctx| internal_router(slot_ctx, internal.clone()));
        }
        let data = data.serve();
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| CtlSlot::new(ctl_ctx, data_slots, manifest, assignments))
            .bridge(&bridge)
            .serve();

        let started = async {
            wait_started(ctx, &data, &ctl, standalone).await?;
            if !metric_options.is_enabled() {
                return Ok(None);
            }
            let tls = metric_options.tls.try_into_server_tls_conf()?;
            let bind_address = &metric_options.bind_address;
            let address = ctx.run_until_cancelled(resolve_bind_address(bind_address));
            let address = address.await.ok_or(DataServerError::Cancelled)?;
            let address = address.map_err(DataServerError::bind("metrics", bind_address))?;
            Ok(Some(PrometheusMetrics::start(address, tls).await?))
        };
        let started = started.await;
        let metrics = match started {
            Ok(metrics) => metrics,
            Err(error) => {
                // Shards may still open: that ends too
                ctx.cancel();
                close_slots(data, ctl).await?;
                return Err(error);
            }
        };
        // The public one, and the internal one if the server has it
        let addresses = data.local_addrs();
        // As Go: some tests wait for this line of a server in a container
        for (name, address) in ["public", "internal"].iter().zip(&addresses) {
            tracing::info!(grpc_server = name, bind_address = %address, "Started Grpc server");
        }
        let port = |server: usize| addresses.get(server).map(SocketAddr::port);
        spawn(self.config.clone().follow(ctx.clone())).detach();
        self.running = Some(Running {
            public_port: port(0),
            internal_port: port(1),
            data,
            ctl,
            metrics,
        });
        Ok(self)
    }

    /// Closes the server, as Go's `Close`, and waits until it has ended. Each data slot closes its
    /// assignments and its shards, then each port gives the calls left 5 s to end, and cuts those
    /// that still wait for their client. The ctl slot refuses every change meanwhile. The metrics
    /// stop last, as they tell of the close too. The context of the server is cancelled by then.
    async fn close(self) -> Result<(), DataServerError> {
        let Some(running) = self.running else {
            return Ok(());
        };
        let closed = close_slots(running.data, running.ctl).await;
        if let Err(error) = &closed {
            tracing::error!(%error, "The data server stopped");
        }
        // Last, as they tell of the close too
        if let Some(metrics) = running.metrics {
            metrics.close().await;
        }
        closed
    }
}

impl<F: Fs + Clone + 'static, R: ReplicationRpc + 'static> fmt::Debug for DataServer<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataServer")
            .field("config", self.config.config())
            .field("standalone", &self.standalone)
            .finish_non_exhaustive()
    }
}

/// Waits until every slot serves, and the `standalone` shards lead, if there are any, or until a
/// slot fails.
///
/// # Errors
///
/// Why a slot failed, or a shard didn't lead, or [`DataServerError::Cancelled`] once `ctx` is
/// cancelled first.
async fn wait_started<D: ShardDirector + 'static>(
    ctx: &CancellationToken,
    data: &SlotsHandle<DataSlot<D>>,
    ctl: &SlotHandle<CtlSlot<D>>,
    standalone: Option<StandaloneShards>,
) -> Result<(), DataServerError> {
    let started = async {
        if let Some(shards) = standalone {
            lead_standalone(ctl, shards).await?;
        }
        // Either set may fail while the other waits for it
        tokio::try_join!(biased; data.ready(), ctl.ready())?;
        Ok(())
    };
    tokio::select! {
        biased;
        // First: a slot that fails counts before the context, which it cancels
        started = started => started,
        () = ctx.cancelled() => Err(DataServerError::Cancelled),
    }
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

/// Closes the slots, as Go's `Close`, and waits until they have ended. Each data slot closes its
/// assignments and its shards, then the ports give the calls left a moment to end. The ctl slot
/// refuses every change meanwhile.
///
/// # Errors
///
/// Why a slot failed, before the close or in the middle of it.
async fn close_slots<D: ShardDirector + 'static>(
    data: SlotsHandle<DataSlot<D>>,
    ctl: SlotHandle<CtlSlot<D>>,
) -> Result<(), DataServerError> {
    data.shutdown();
    ctl.shutdown();
    let (data, ctl) = (data.await, ctl.await);
    Ok(data.and(ctl)?)
}

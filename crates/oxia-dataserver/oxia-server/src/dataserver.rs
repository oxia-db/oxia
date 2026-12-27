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

use grpc_compio::BoxError;
use grpc_compio::server::{
    Listener, Routes, Server, Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle,
};
use oxia_async::CancellationToken;
use oxia_ctl::manifest::Manifest;
use oxia_lifecycle::Lifecycle;
use oxia_metrics::PrometheusMetrics;
use oxia_net::resolve_bind_address;
use oxia_shard::replication::{
    GrpcReplicationProvider, InstanceIdSource, ReplicationProvider, ReplicationProviderFactory,
};
use oxia_shard::{Director, ShardDirector};
use oxia_tls::{ClientTlsConfig, TlsOptions};
use roble::{FileFs, Fs};
use tokio::sync::oneshot;

use crate::config::{DataServerConfig, StandaloneShards};
use crate::error::DataServerError;
use crate::grpc::{
    AuthorityCheck, GrpcServer, InstanceCheck, internal_routes, opens_shard, public_routes,
    route_call,
};
use crate::slot::{CtlSlot, DataSlot, DataSlotConfig, ShardPlacement, ToCtl};

#[cfg(test)]
#[path = "test/dataserver/mod.rs"]
mod tests;

/// A data server, as Go's `Server`, or its `Standalone`: a member of a cluster, or a server that
/// leads every shard itself.
///
/// It is made in a context, from its configuration, where its files are, and how its leaders call
/// their followers. Nothing runs until its [`bootstrap`](Lifecycle::bootstrap), and nothing once its
/// [`close`](Lifecycle::close) returns. Dropped once it has started, it ends all that it runs too,
/// which nothing waits for.
#[must_use = "a server runs nothing until its bootstrap, and closes once dropped"]
pub struct DataServer<F = FileFs, R = GrpcReplicationProvider>
where
    // Only the simulated cluster of oxia-integration sets it. roble's FileFs lists and makes
    // directories, reads the disk usage, and locks through std or libc, around compio, so
    // compio-sim's disk doesn't see those calls.
    // TODO: remove F and the setter `fs` once those calls run on the simulated disk by themselves
    // (https://github.com/mattisonchao/compio-sim/issues/343), or once roble makes them through
    // compio. Only here: oxia-shard, oxia-db and oxia-ctl keep their parameter for good, for the
    // tests on disks that fail.
    F: Fs + Clone + 'static,
    R: ReplicationProvider + 'static,
{
    /// The parent of the contexts of what the server runs. Cancelled by the host, by the slots of
    /// the server as they end, or by its close.
    ctx: CancellationToken,
    config: DataServerConfig,
    fs: F,
    /// Without the TLS of the replication, which the start loads.
    replication_provider_factory: ReplicationProviderFactory<R>,
    /// The shards that the server leads by itself, without a coordinator.
    standalone: Option<StandaloneShards>,
    /// None until the slots start. Dropped, they close by themselves.
    data: Option<SlotsHandle<DataSlot<Director<F, R>>>>,
    /// Starts with the data slots.
    ctl: Option<SlotHandle<CtlSlot<Director<F, R>>>>,
    /// None until the slots are ready, and if they are disabled.
    metrics: Option<PrometheusMetrics>,
}

impl DataServer {
    /// A member of a cluster, as Go's `New`, whose coordinator gives it its shards, unless it is
    /// [`standalone`](Self::standalone). Its files are on the disk.
    ///
    /// The `config` is a [`Config`](crate::config::Config), which never changes, or a
    /// [`DataServerConfig`] of a file: the server watches it as it runs, and applies what it can of
    /// each version, the level of the logs.
    ///
    /// The context goes both ways. The host cancels `ctx` to have the server close, or stop its
    /// start. The server cancels it as it fails, and as it closes. So each has one of its own.
    pub fn new(ctx: CancellationToken, config: impl Into<DataServerConfig>) -> Self {
        DataServer {
            ctx,
            config: config.into(),
            fs: FileFs,
            replication_provider_factory: ReplicationProviderFactory::new(
                GrpcReplicationProvider::new,
            ),
            standalone: None,
            data: None,
            ctl: None,
            metrics: None,
        }
    }
}

impl<F: Fs + Clone + 'static, R: ReplicationProvider + 'static> DataServer<F, R> {
    /// Puts the `MANIFEST`, the databases and the logs on `fs`, such as the disk of a simulation.
    pub fn fs<G: Fs + Clone + 'static>(self, fs: G) -> DataServer<G, R> {
        DataServer {
            ctx: self.ctx,
            config: self.config,
            fs,
            replication_provider_factory: self.replication_provider_factory,
            standalone: self.standalone,
            data: None,
            ctl: None,
            metrics: None,
        }
    }

    /// Has the leaders call their followers through the provider that `new_replication_provider`
    /// makes on each data slot, as Go's `NewWithGrpcProvider` takes its `ReplicationRpcProvider`:
    /// from the TLS of the replication, if any, and from the source of the id of the instance that
    /// the server is bound to. The server closes each provider once the shards of its slot are.
    pub fn replication_provider<S: ReplicationProvider + 'static>(
        self,
        new_replication_provider: impl Fn(Option<ClientTlsConfig>, InstanceIdSource) -> Rc<S>
        + Send
        + Sync
        + 'static,
    ) -> DataServer<F, S> {
        DataServer {
            ctx: self.ctx,
            config: self.config,
            fs: self.fs,
            replication_provider_factory: ReplicationProviderFactory::new(new_replication_provider),
            standalone: self.standalone,
            data: None,
            ctl: None,
            metrics: None,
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
        self.grpc_port(0)
    }

    /// The port that the coordinator and the other members call, as Go's `InternalPort`, once the
    /// server has started. A [standalone](Self::standalone) one has none.
    #[must_use]
    pub fn internal_port(&self) -> Option<u16> {
        self.grpc_port(1)
    }

    /// The port that the metrics are served on, if they are, once the server has started.
    #[must_use]
    pub fn metrics_port(&self) -> Option<u16> {
        self.metrics.as_ref().map(PrometheusMetrics::port)
    }

    /// The port of a gRPC server of the data slots: 0 for the public one, 1 for the internal one.
    fn grpc_port(&self, server: usize) -> Option<u16> {
        let addresses = self.data.as_ref()?.local_addrs();
        addresses.get(server).map(SocketAddr::port)
    }
}

impl<F, R> Lifecycle for DataServer<F, R>
where
    F: Fs + Clone + Send + Sync + 'static,
    R: ReplicationProvider + 'static,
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
    /// another start takes a new server, in a new one.
    async fn bootstrap(&mut self) -> Result<(), DataServerError> {
        if self.data.is_some() {
            return Ok(());
        }
        let (ctx, standalone) = (&self.ctx, self.standalone);
        let is_standalone = standalone.is_some();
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
        let replication_tls = config.replication.tls.try_into_client_tls_conf()?;
        let replication_provider_factory =
            self.replication_provider_factory.with_tls(replication_tls);
        config.storage.wal.warn_ignored();
        config.fill_defaults();
        config.validate()?;
        // The look-up of the host of an address may take long
        let opening = async {
            // Go configures and binds the internal port first
            let (manifest, internal) = if is_standalone {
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
        let slot_config = DataSlotConfig::new(config, fs, replication_provider_factory, latest);
        let (data_ctx, ctl_ctx) = (ctx.clone(), ctx.clone());
        let followed = self.config.clone();
        let mut data = Slots::new("data", data_slots)
            .mailbox(move |_: SlotContext| DataSlot::new(data_ctx.clone(), &slot_config))
            .bridge(&bridge)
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
                    // They come once the shards of a standalone server lead: its clients find it ready
                    while is_standalone && !assignments.initialized() {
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
        if let Some(internal) = internal {
            data = data.add_server(move |slot_ctx: SlotContext<DataSlot<Director<F, R>>>| {
                let server = internal.clone();
                async move {
                    let server = server.build().await?;
                    let routes = internal_routes(&slot_ctx);
                    let placement = ShardPlacement::new(slot_ctx.clone(), opens_shard);
                    Ok::<_, BoxError>(
                        server
                            .route_by(placement, route_call)
                            .layer(InstanceCheck { slot_ctx })
                            .add_routes(routes),
                    )
                }
            });
        }
        let data = data.serve();
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| {
                CtlSlot::new(ctl_ctx, &followed, data_slots, manifest, assignments)
            })
            .bridge(&bridge)
            .serve();
        let (data, ctl) = (self.data.insert(data), self.ctl.insert(ctl));

        let started = async {
            let ready = async {
                if let Some(shards) = standalone {
                    ask_to_lead(ctl, shards).await?;
                }
                // Either set may fail while the other waits for it
                tokio::try_join!(biased; data.ready(), ctl.ready())?;
                if !metric_options.is_enabled() {
                    return Ok(None);
                }
                let tls = metric_options.tls.try_into_server_tls_conf()?;
                let bind_address = &metric_options.bind_address;
                let address = resolve_bind_address(bind_address).await;
                let address = address.map_err(DataServerError::bind("metrics", bind_address))?;
                Ok::<_, DataServerError>(Some((address, tls)))
            };
            let metrics = tokio::select! {
                biased;
                // First: a slot that fails counts before the context, which it cancels
                ready = ready => ready?,
                () = ctx.cancelled() => return Err(DataServerError::Cancelled),
            };
            let Some((address, tls)) = metrics else {
                return Ok(None);
            };
            // Not cut by the context: dropped halfway, its slot would keep the port for a while
            Ok(Some(PrometheusMetrics::start(address, tls).await?))
        };
        match started.await {
            Ok(metrics) => self.metrics = metrics,
            Err(error) => {
                // Shards may still open: that ends too. Why a slot failed counts first
                self.close().await?;
                return Err(error);
            }
        }
        // The public one, and the internal one if the server has it
        let addresses = data.local_addrs();
        // As Go: some tests wait for this line of a server in a container
        for (name, address) in ["public", "internal"].iter().zip(&addresses) {
            tracing::info!(grpc_server = name, bind_address = %address, "Started Grpc server");
        }
        Ok(())
    }

    /// Closes the server, as Go's `Close`: cancels its context, then waits until all that it runs
    /// has ended, all of it on its slots. Nothing of it runs once this returns, even if it failed:
    /// but a slot whose thread is blocked as another one fails, which grpc-compio leaves behind,
    /// and logs.
    ///
    /// Each data slot closes its assignments and its shards, then each port gives the calls left
    /// 5 s to end, and cuts those that still wait for their client. The ctl slot refuses every
    /// change meanwhile. The metrics stop last, as they tell of the close too.
    async fn close(&mut self) -> Result<(), DataServerError> {
        self.ctx.cancel();
        // The slots of grpc-compio know no context: they are told
        if let Some(data) = &self.data {
            data.shutdown();
        }
        if let Some(ctl) = &self.ctl {
            ctl.shutdown();
        }
        // Both, whatever the result of each, and whether the server started or not
        let data = match self.data.take() {
            Some(data) => data.await,
            None => Ok(()),
        };
        let ctl = match self.ctl.take() {
            Some(ctl) => ctl.await,
            None => Ok(()),
        };
        // Why the slots failed: the data slots first
        let closed = data.and(ctl).map_err(DataServerError::from);
        if let Err(error) = &closed {
            tracing::error!(%error, "The data server stopped");
        }
        // Last, as they tell of the close too
        if let Some(metrics) = self.metrics.take() {
            metrics.close().await;
        }
        closed
    }
}

impl<F: Fs + Clone + 'static, R: ReplicationProvider + 'static> fmt::Debug for DataServer<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataServer")
            .field("config", self.config.config())
            .field("standalone", &self.standalone)
            .finish_non_exhaustive()
    }
}

/// Asks the ctl slot of a standalone server to have the data slots lead `shards`, before the public
/// port serves, and waits until they do.
async fn ask_to_lead<D: ShardDirector + 'static>(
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

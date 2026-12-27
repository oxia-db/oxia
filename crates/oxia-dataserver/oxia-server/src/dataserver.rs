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

use grpc_compio::server::{SlotHandle, SlotsHandle};
use oxia_async::{CancellationToken, Promise, Resolver, promise};
use oxia_ctl::manifest::Manifest;
use oxia_lifecycle::Lifecycle;
use oxia_metrics::PrometheusMetrics;
use oxia_net::resolve_bind_address;
use oxia_shard::replication::{
    GrpcReplicationProvider, InstanceIdSource, ReplicationProvider, ReplicationProviderFactory,
};
use oxia_shard::{Director, ShardDirector};
use oxia_tls::ClientTlsConfig;
use roble::{FileFs, Fs};
use tokio::sync::oneshot;

use crate::config::{DataServerConfig, InitialShards};
use crate::error::DataServerError;
use crate::grpc::GrpcServer;
use crate::slot::{Bridge, CtlSlot, CtlSlots, DataSlot, DataSlotConfig, DataSlots, ToCtl};

#[cfg(test)]
#[path = "test/dataserver/mod.rs"]
mod tests;

/// A data server, as Go's `Server`: a member of a cluster, whose coordinator gives it its shards.
/// One that is given its [`initial_shards`](Self::initial_shards) needs no coordinator, as Go's
/// `Standalone`.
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
    /// The shards that the server leads by itself before it is ready, without a coordinator.
    initial_shards: Option<InitialShards>,
    /// None until the slots start. Dropped, they close by themselves.
    data: Option<SlotsHandle<DataSlot<Director<F, R>>>>,
    /// Starts with the data slots.
    ctl: Option<SlotHandle<CtlSlot<Director<F, R>>>>,
    /// None until the slots are ready, and if they are disabled.
    metrics: Option<PrometheusMetrics>,
    /// Who waits for the server to be ready, if anyone.
    ready: Option<Resolver<Ports>>,
}

/// The ports of a server that is [ready](DataServer::ready).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ports {
    /// The one that the clients call, as Go's `PublicPort`.
    pub public: u16,
    /// The one that the coordinator and the other members call, as Go's `InternalPort`. A server
    /// that has [its shards](DataServer::initial_shards) from the start has none.
    pub internal: Option<u16>,
    /// The one that the metrics are served on, if they are enabled.
    pub metrics: Option<u16>,
}

impl DataServer {
    /// A member of a cluster, as Go's `New`, whose coordinator gives it its shards, unless it
    /// has [`initial_shards`](Self::initial_shards). Its files are on the disk.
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
            initial_shards: None,
            data: None,
            ctl: None,
            metrics: None,
            ready: None,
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
            initial_shards: self.initial_shards,
            data: None,
            ctl: None,
            metrics: None,
            ready: None,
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
            initial_shards: self.initial_shards,
            data: None,
            ctl: None,
            metrics: None,
            ready: None,
        }
    }

    /// Has the server lead `shards` by itself, all those of the namespace `default`, with a
    /// replication factor of one, before it is ready. Without it, the server waits for a
    /// coordinator to give it its shards.
    ///
    /// So the server needs no coordinator, as Go's standalone server, for development and tests: it
    /// opens no `MANIFEST` and no internal port, whose configuration it ignores, and tells the
    /// clients that the authority they connected to leads every shard. It is temporary: once the
    /// coordinator is written in Rust, such a server embeds it.
    ///
    /// A shard that can't be opened or refuses to lead fails the start with
    /// [`DataServerError::LeadershipFailed`], such as one whose log is corrupted, one that has
    /// enabled a feature that isn't of such a server, or one at the last term.
    ///
    /// The rest of the configuration is used as that of any server, though two sections are of no
    /// use here. The TLS of the replication is loaded, and fails the start if it can't be, for
    /// followers that no shard has. The interval of the checksums has each leader wake as often,
    /// and record nothing: these shards don't enable the checksum of their database, and one that
    /// has enabled it refuses to lead. A negative interval saves the wake-ups.
    pub fn initial_shards(self, shards: InitialShards) -> Self {
        DataServer {
            initial_shards: Some(shards),
            ..self
        }
    }

    /// The ports of the server, once it is ready: every slot serves, and the metrics if they are
    /// enabled. It is asked before the [`bootstrap`](Lifecycle::bootstrap), which lasts as long as
    /// the server. The promise is broken if the start fails, or if the context is cancelled first. A
    /// second one takes the place of the first, which breaks.
    pub fn ready(&mut self) -> Promise<Ports> {
        let (resolver, ready) = promise();
        self.ready = Some(resolver);
        ready
    }
}

impl<F, R> Lifecycle for DataServer<F, R>
where
    F: Fs + Clone + Send + Sync + 'static,
    R: ReplicationProvider + 'static,
{
    type Error = DataServerError;

    /// Starts the server, then waits for the end of its context: whoever runs the server only has
    /// this to wait for, and [closes](Self::close) it then. It must be called on a runtime of
    /// compio's, which the server needs until it has closed. The server says when it is
    /// [ready](Self::ready).
    ///
    /// The context ends for whoever cancels it, during the start or after it, and if the server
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
    /// The start failed: the configuration is refused; the `MANIFEST` can't be opened, the TLS or
    /// the authentication of a port can't be configured, a port can't be bound, that of the metrics
    /// too, or a slot fails as it starts, but for one whose end cancels the context first: the close
    /// then says why.
    ///
    /// What the server started has then ended, and its ports are free. Its context may be cancelled:
    /// another start takes a new server, in a new one.
    async fn bootstrap(&mut self) -> Result<(), DataServerError> {
        // Dropped before the server is ready, it breaks the promise
        let ready = self.ready.take();
        let (ctx, initial_shards) = (&self.ctx, self.initial_shards);
        if self.data.is_some() {
            ctx.cancelled().await;
            return Ok(());
        }
        let (mut config, fs) = (self.config.config().clone(), self.fs.clone());
        if ctx.is_cancelled() {
            return Ok(());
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
            let member = if initial_shards.is_some() {
                None
            } else {
                let manifest = Manifest::open(fs.clone(), &config.storage.database.dir).await?;
                let internal = GrpcServer::new("internal gRPC", &config.server.internal).await?;
                Some((manifest, internal))
            };
            let public = GrpcServer::new("public gRPC", &config.server.public).await?;
            let metrics = &config.observability.metric;
            let metrics = if metrics.is_enabled() {
                let tls = metrics.tls.try_into_server_tls_conf()?;
                let address = resolve_bind_address(&metrics.bind_address).await;
                let address =
                    address.map_err(DataServerError::bind("metrics", &metrics.bind_address))?;
                Some((address, tls))
            } else {
                None
            };
            Ok::<_, DataServerError>((member, public, metrics))
        };
        let Some(opened) = ctx.run_until_cancelled(opening).await else {
            return Ok(());
        };
        let (member, public, metrics) = opened?;
        let data_slots = config.server.cores().get();

        let bridge = Bridge::new();
        let (assignments, latest) = oxia_async::watch();
        let slot_config = DataSlotConfig::new(config, fs, replication_provider_factory, latest);
        let mut data = DataSlots::new(ctx.clone(), slot_config, &bridge, public);
        let followed = self.config.clone();
        let mut ctl = CtlSlots::new(ctx.clone(), followed, data_slots, assignments, &bridge);
        if let Some((manifest, internal)) = member {
            data = data.internal(internal);
            ctl = ctl.manifest(manifest);
        }
        let (data, ctl) = (data.bootstrap(), ctl.bootstrap());
        let (data, ctl) = (self.data.insert(data), self.ctl.insert(ctl));

        let mut started = tokio::select! {
            biased;
            // First: a slot that fails counts before the context, which it cancels
            ready = async {
                if let Some(shards) = initial_shards {
                    ask_to_lead(ctl, shards).await?;
                }
                // Either set may fail while the other waits for it
                tokio::try_join!(biased; data.ready(), ctl.ready())?;
                Ok(())
            } => ready,
            () = ctx.cancelled() => return Ok(()),
        };
        if started.is_ok()
            && let Some((address, tls)) = metrics
        {
            // Not cut by the context: dropped halfway, its slot would keep the port for a while
            match PrometheusMetrics::start(address, tls).await {
                Ok(metrics) => self.metrics = Some(metrics),
                Err(error) => started = Err(error.into()),
            }
        }
        if let Err(error) = started {
            // Shards may still open: that ends too. Why a slot failed counts first
            self.close().await?;
            return Err(error);
        }
        // The public one, and the internal one if the server has it
        let addresses = data.local_addrs();
        // As Go: some tests wait for this line of a server in a container
        for (name, address) in ["public", "internal"].iter().zip(&addresses) {
            tracing::info!(grpc_server = name, bind_address = %address, "Started Grpc server");
        }
        if let Some(ready) = ready {
            let port = |server: usize| addresses.get(server).map(SocketAddr::port);
            ready.resolve(Ports {
                public: port(0).expect("the data slots serve the public port"),
                internal: port(1),
                metrics: self.metrics.as_ref().map(PrometheusMetrics::port),
            });
        }
        ctx.cancelled().await;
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
            .field("initial_shards", &self.initial_shards)
            .finish_non_exhaustive()
    }
}

/// Asks the ctl slot to have the data slots lead the initial `shards`, before the public port
/// serves, and waits until they do.
async fn ask_to_lead<D: ShardDirector + 'static>(
    ctl: &SlotHandle<CtlSlot<D>>,
    shards: InitialShards,
) -> Result<(), DataServerError> {
    let (reply, led) = oneshot::channel();
    // Fails, as the answer then does, if the ctl slot has stopped
    let _ = ctl.mailbox().mail(ToCtl::Lead { shards, reply }).await;
    match led.await {
        // Of a slot that stopped, the wait for the slots says why
        Ok(Err(DataServerError::SlotStopped)) | Err(_) => Ok(()),
        Ok(led) => led,
    }
}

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
//! ([`DataSlot`](oxia_ds_slot::DataSlot)), which run the shards and serve the ports, and
//! the ctl slot ([`CtlSlot`](oxia_ds_slot::CtlSlot)).

use std::fmt;
use std::sync::Arc;

use grpc_compio::server::{ServerBridge, SlotHandle, SlotsHandle};
use oxia_async::CancellationToken;
use oxia_ds_config::{DataServerConfig, InitialShards};
use oxia_ds_shard::Director;
use oxia_ds_shard::transport::{
    GrpcReplicationProvider, ReplicationProvider, ReplicationProviderFactory,
};
use oxia_ds_slot::{
    Bridge, CtlSlot, CtlSlots, DataSlot, DataSlotConfig, DataSlots, Lead, Manifest, SharedState,
    ToCtl,
};
use oxia_lifecycle::Lifecycle;
use oxia_metrics::PrometheusMetrics;
use oxia_net::resolve_bind_address;
use oxia_rpc::error::GrpcServerError;
use oxia_rpc::server::GrpcServer;
use roble::{FileFs, Fs};
use tokio::sync::oneshot;

use crate::error::{DataServerError, SlotError};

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
    // Only the simulated cluster of oxia-integration gives `with_providers` another one than FileFs.
    // roble's FileFs lists and makes directories, reads the disk usage, and locks through std or
    // libc, around compio, so compio-sim's disk doesn't see those calls.
    // TODO: remove F and the argument `fs` once those calls run on the simulated disk by themselves
    // (https://github.com/mattisonchao/compio-sim/issues/343), or once roble makes them through
    // compio. Only here: oxia-ds-slot, oxia-ds-shard and oxia-ds-db keep their parameter for good, for the
    // tests on disks that fail.
    F: Fs + Clone + 'static,
    R: ReplicationProvider + 'static,
{
    /// The parent of the contexts of what the server runs, and a child of the host's, which ends it.
    /// The close cancels it too, and nothing that the server runs does.
    ctx: CancellationToken,
    config: DataServerConfig,
    fs: F,
    /// Without the TLS of the replication, which the start loads.
    replication_provider_factory: ReplicationProviderFactory<R>,
    /// The shards that the server leads by itself before it is ready, without a coordinator.
    initial_shards: Option<InitialShards>,
    /// None until the slots start. Dropped, they close by themselves.
    data: Option<SlotsHandle<DataSlot<Director<F, R>>>>,
    /// Cancelled as soon as one of the data slots stops. They have it once they start.
    data_stopping: CancellationToken,
    /// Starts with the data slots.
    ctl: Option<SlotHandle<CtlSlot<Director<F, R>>>>,
    /// None until the slots are ready, and if they are disabled.
    metrics: Option<PrometheusMetrics>,
}

impl DataServer {
    /// A member of a cluster, as Go's `New`, whose coordinator gives it its shards, unless it
    /// has [`initial_shards`](Self::initial_shards). Its files are on the disk.
    ///
    /// The `config` is a [`Config`](oxia_ds_config::Config), which never changes, or a
    /// [`DataServerConfig`] of a file: the server watches it as it runs, and applies what it can of
    /// each version, the level of the logs.
    ///
    /// The host cancels `ctx` to have the server close, or stop its start. The server makes a child
    /// of it, and never cancels it: a host can give the same one to all that it runs.
    pub fn new(ctx: CancellationToken, config: impl Into<DataServerConfig>) -> Self {
        DataServer::with_providers(ctx, config, FileFs, ReplicationProviderFactory::default())
    }
}

impl<F: Fs + Clone + 'static, R: ReplicationProvider + 'static> DataServer<F, R> {
    /// As [`new`](DataServer::new), with its `MANIFEST`, its databases and its logs on `fs`, and with
    /// leaders that call their followers through the providers of `replication`, as Go's
    /// `NewWithGrpcProvider` takes its `ReplicationRpcProvider`.
    ///
    /// Each data slot makes a provider of its own, from the TLS of the replication in the
    /// configuration, and from the source of the id of the instance that the server is bound to. The
    /// slot closes it once its shards are closed.
    pub fn with_providers(
        ctx: CancellationToken,
        config: impl Into<DataServerConfig>,
        fs: F,
        replication: ReplicationProviderFactory<R>,
    ) -> Self {
        DataServer {
            ctx: ctx.child_token(),
            config: config.into(),
            fs,
            replication_provider_factory: replication,
            initial_shards: None,
            data: None,
            data_stopping: CancellationToken::new(),
            ctl: None,
            metrics: None,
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
    /// [`SlotError::LeadershipFailed`], such as one whose log is corrupted, one that has
    /// enabled a feature that isn't of such a server, or one at the last term.
    ///
    /// The rest of the configuration is used as that of any server, though two sections are of no
    /// use here. The TLS of the replication is loaded, and fails the start if it can't be, for
    /// followers that no shard has. The interval of the checksums has each leader wake as often,
    /// and record nothing: these shards don't enable the checksum of their database, and one that
    /// has enabled it refuses to lead. A negative interval saves the wake-ups.
    pub fn initial_shards(mut self, shards: InitialShards) -> Self {
        self.initial_shards = Some(shards);
        self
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
    /// compio's, which the server needs until it has closed.
    ///
    /// It is the one way to run a server. A host that has more to do meanwhile runs it on a task of
    /// its own, knows the ports from the configuration, and asks the health service of a port
    /// whether the server serves. The metrics are served last, once the slots are ready.
    ///
    /// # Errors
    ///
    /// The start failed: the configuration is refused; the `MANIFEST` can't be opened, the TLS or
    /// the authentication of a port can't be configured, a port can't be bound, that of the metrics
    /// too, the initial shards can't lead, or a slot fails before the slots are ready.
    ///
    /// What the server started has then ended, and its ports are free. Another start takes a new
    /// server.
    ///
    /// # Panics
    ///
    /// If a slot of a server that has started ends before anyone closes it: a slot never does by
    /// itself, so it panicked, or a port broke, such as one that can accept no more. For a data slot, the
    /// panic comes at once, and the log says which one failed, and why: the others would go on for
    /// seconds, on files that nobody closes in order any more. The ctl slot has no port that breaks.
    ///
    /// It is a bug, which may leave a shard half-updated: nothing is closed in order. What the shards
    /// acknowledged is in their logs. A binary should end on it, wherever it comes, as `oxia-rs` does
    /// with `oxia_panic::exit_on_panic`. The server doesn't choose that for whoever embeds it, whose
    /// process would end. A host that goes on has no server left to close: the panic drops it with
    /// the task that runs it, and its slots then end, which nothing waits for. The panic of a task
    /// that isn't a slot's own goes unnoticed without such a hook, and its slot goes on.
    async fn bootstrap(&mut self) -> Result<(), DataServerError> {
        let (ctx, initial_shards) = (&self.ctx, self.initial_shards);
        if let Some(ctl) = &mut self.ctl {
            wait_for_cancel(ctx, &self.data_stopping, ctl).await;
            return Ok(());
        }
        if ctx.is_cancelled() {
            return Ok(());
        }
        let (mut config, fs) = (self.config.config().clone(), self.fs.clone());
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
                let address = address.map_err(|source| GrpcServerError::BindFailed {
                    name: "metrics".to_owned(),
                    bind_address: metrics.bind_address.clone(),
                    source,
                })?;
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
        // The health checks cross from each port to the ctl slot, and the calls for the whole server from
        // the internal one, which isn't there if the server has initial shards
        let health = ServerBridge::new().label("public-to-ctl");
        let calls = ServerBridge::new().label("internal-to-ctl");
        let member =
            member.map(|(manifest, internal)| ((manifest, calls.clone()), (internal, calls)));
        let (ctl_member, internal) = member.unzip();

        let bridge = Bridge::new();
        // Without a `MANIFEST`, nothing sets it
        let instance_id = ctl_member
            .as_ref()
            .map(|(manifest, _)| manifest.shared_instance_id());
        let slot_config = DataSlotConfig::new(config, fs, replication_provider_factory);
        let (shared, assignments) = SharedState::new(&slot_config, instance_id.unwrap_or_default());
        let leaders = Arc::clone(&shared.leaders);
        let data = DataSlots::new(
            ctx.clone(),
            slot_config,
            shared,
            &bridge,
            (public, health.clone()),
            internal,
        );
        let followed = self.config.clone();
        let ctl = CtlSlots::new(
            ctx.clone(),
            followed,
            leaders,
            assignments,
            &bridge,
            health,
            ctl_member,
        );
        let ((data, stopping), ctl) = (data.bootstrap(), ctl.bootstrap());
        self.data_stopping = stopping;
        let (data, ctl) = (self.data.insert(data), self.ctl.insert(ctl));

        let mut started = tokio::select! {
            biased;
            () = ctx.cancelled() => return Ok(()),
            ready = async {
                if let Some(shards) = initial_shards {
                    let (reply, led) = oneshot::channel();
                    // Fails, as the answer then does, if the ctl slot has stopped
                    let _ = ctl.mailbox().mail(ToCtl::Lead(Lead { shards, reply })).await;
                    match led.await {
                        // The end of its set says why a slot stopped. Not the wait for the slots to be
                        // ready: they may have been, or may wait for one that is gone
                        Ok(Err(SlotError::SlotStopped | SlotError::ServerClosing)) | Err(_) => {
                            return Err(first_end(data, ctl).await.into());
                        }
                        Ok(led) => led?,
                    }
                }
                // Either set may fail while the other waits for it
                tokio::try_join!(biased; data.ready(), ctl.ready())?;
                Ok(())
            } => ready,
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
        // Also for a slot that failed since it was ready
        wait_for_cancel(ctx, &self.data_stopping, ctl).await;
        Ok(())
    }

    /// Closes the server, as Go's `Close`: cancels its context, not the host's, then waits until all
    /// that it runs has ended, all of it on its slots. Nothing of it runs once this returns, even if a
    /// slot failed as it closed, which it says: but a slot whose thread is blocked as another one
    /// fails, which grpc-compio leaves behind, and logs.
    ///
    /// Each data slot closes its assignments and its shards, then each port gives the calls left
    /// 5 s to end, and cuts those that still wait for their client. The ctl slot refuses every
    /// change meanwhile, and stops next. The metrics stop last, as they tell of the close too.
    async fn close(&mut self) -> Result<(), DataServerError> {
        self.ctx.cancel();
        // The slots of grpc-compio know no context: they are told. The data slots first: their calls
        // that crossed to the ctl slot end before it stops. Both, whatever the result of each, and
        // whether the server started or not
        let data = match self.data.take() {
            Some(data) => {
                data.shutdown();
                data.await
            }
            None => Ok(()),
        };
        let ctl = match self.ctl.take() {
            Some(ctl) => {
                ctl.shutdown();
                ctl.await
            }
            None => Ok(()),
        };
        // Why a slot failed as it closed: the data slots first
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

/// Waits until `ctx`, the context of a server that has started, is cancelled.
///
/// # Panics
///
/// If a slot stops first: nobody closed it, so it failed. For a data slot, of which `stopping` tells, it
/// doesn't wait until the others have ended: in a process that goes on meanwhile, their threads end in the middle
/// of their I/O.
async fn wait_for_cancel<C>(
    ctx: &CancellationToken,
    stopping: &CancellationToken,
    ctl: &mut SlotHandle<C>,
) {
    tokio::select! {
        biased;
        () = ctx.cancelled() => {}
        () = stopping.cancelled() => {
            panic!("a data slot of the data server failed: the log says which, and why")
        }
        ended = ctl => {
            let error = ended.map_or_else(SlotError::from, |()| SlotError::SlotStopped);
            panic!("the ctl slot of the data server failed: {error}")
        }
    }
}

/// Why the first of the two sets of slots ends, which none does before it is told to unless a slot
/// failed. It ends once all of its slots have.
async fn first_end<D, C>(data: &mut SlotsHandle<D>, ctl: &mut SlotHandle<C>) -> SlotError {
    let ended = tokio::select! {
        biased;
        ended = data => ended,
        ended = ctl => ended,
    };
    ended.map_or_else(SlotError::from, |()| SlotError::SlotStopped)
}

impl<F: Fs + Clone + 'static, R: ReplicationProvider + 'static> fmt::Debug for DataServer<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataServer")
            .field("config", self.config.config())
            .field("initial_shards", &self.initial_shards)
            .finish_non_exhaustive()
    }
}

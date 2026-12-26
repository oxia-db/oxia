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

//! A data server on grpc-compio's slots: what it starts from, and how it starts.

use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;

use grpc_compio::server::{Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle};
use oxia_async::CancellationToken;
use oxia_ctl::manifest::Manifest;
use oxia_metrics::PrometheusMetrics;
use oxia_net::resolve_bind_address;
use oxia_rt::FirstPanic;
use oxia_shard::rpc::{ReplicationRpc, ReplicationRpcProvider};
use oxia_shard::{Director, ShardDirector};
use oxia_tls::{TlsError, TlsOptions};
use roble::{FileFs, Fs};
use tokio::sync::oneshot;

use super::running::ServerSlots;
use super::{RunningServer, StandaloneShards};
use crate::config::Config;
use crate::error::DataServerError;
use crate::port::{Port, without_port};
use crate::route::{internal_router, public_router};
use crate::slot::{CtlSlot, DataSlot, NewRpc, SlotConfig, ToCtl};

/// A data server that hasn't started: its context, its configuration, where its files are, and how
/// its leaders call their followers. Nothing runs until its [`bootstrap`](Self::bootstrap).
#[must_use = "a server runs nothing until its bootstrap"]
pub struct Server<F = FileFs, R = ReplicationRpcProvider> {
    /// Cancelled by the host, or by the slots of the server as they end.
    ctx: CancellationToken,
    config: Config,
    fs: F,
    rpc: RpcOfConfig<R>,
    /// The shards that the server leads by itself, without a coordinator.
    standalone: Option<StandaloneShards>,
}

/// Makes the [`NewRpc`] of a server from its configuration, whose TLS it may refuse.
type RpcOfConfig<R> = Box<dyn FnOnce(&Config) -> Result<NewRpc<R>, TlsError> + Send>;

impl Server {
    /// A member of a cluster, as Go's `New`, whose coordinator gives it its shards, unless it is
    /// [`standalone`](Self::standalone). Its files are on the disk.
    ///
    /// The context goes both ways. The host cancels `ctx` to have the server close, or stop its
    /// start. The server cancels it as it ends, as when it fails. So each has one of its own.
    pub fn new(ctx: CancellationToken, config: Config) -> Self {
        let rpc = |config: &Config| {
            let tls = config.replication.tls.try_into_client_tls_conf()?;
            let new_rpc = move |instance_id: Box<dyn Fn() -> String>| {
                ReplicationRpcProvider::new(tls.clone(), instance_id)
            };
            Ok(Box::new(new_rpc) as NewRpc<_>)
        };
        Server {
            ctx,
            config,
            fs: FileFs,
            rpc: Box::new(rpc),
            standalone: None,
        }
    }
}

impl<F, R> Server<F, R> {
    /// Puts the `MANIFEST`, the databases and the logs on `fs`, such as the disk of a simulation.
    pub fn fs<G>(self, fs: G) -> Server<G, R> {
        Server {
            ctx: self.ctx,
            config: self.config,
            fs,
            rpc: self.rpc,
            standalone: self.standalone,
        }
    }

    /// Has the leaders call their followers through the provider that `new_rpc` makes on each data
    /// slot, as Go's `NewWithGrpcProvider` takes its `ReplicationRpcProvider`: from a function that
    /// gives the id of the instance that the server is bound to, empty until the slot knows it. The
    /// server closes each provider once the shards of its slot are.
    pub fn rpc<S: 'static>(
        self,
        new_rpc: impl Fn(Box<dyn Fn() -> String>) -> Rc<S> + Send + Sync + 'static,
    ) -> Server<F, S> {
        Server {
            ctx: self.ctx,
            config: self.config,
            fs: self.fs,
            rpc: Box::new(|_| Ok(Box::new(new_rpc))),
            standalone: self.standalone,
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
        Server {
            standalone: Some(shards),
            ..self
        }
    }
}

impl<F, R> Server<F, R>
where
    F: Fs + Clone + Send + Sync + 'static,
    R: ReplicationRpc + 'static,
{
    /// Starts the server, and waits until it is ready, or until its context is cancelled. It is
    /// ready once every slot serves, and the metrics if they are enabled. It must be called on a
    /// runtime of compio's, which the server needs until it has ended.
    ///
    /// The caller then waits for the context, and [closes](crate::DataServer::close) the server,
    /// which doesn't close by itself. The context ends for whoever cancels it, and if the server
    /// fails, which takes a bug, such as a panic: a slot that ends, or a task of one that panics,
    /// cancels it, and the close says why. The other slots go on until that close, and so does the
    /// slot of the task, with a shard that may be half-updated: the caller shouldn't take long.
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
    pub async fn bootstrap(self) -> Result<RunningServer<F, R>, DataServerError> {
        let Server {
            ctx,
            mut config,
            fs,
            rpc,
            standalone,
        } = self;
        if ctx.is_cancelled() {
            return Err(DataServerError::Cancelled);
        }
        if let Some(shards) = &standalone {
            // Its shards have no checksums of their databases, and no followers to call
            config.scheduler.checksum.interval = oxia_config::Duration::from_secs(-1);
            config.replication.tls = TlsOptions::default();
            tracing::info!(options = ?config, ?shards, "Starting Oxia standalone");
        }
        let new_rpc = rpc(&config)?;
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
                let internal = Port::new("internal gRPC", &config.server.internal).await?;
                (Some(manifest), Some(internal))
            };
            let public = Port::new("public gRPC", &config.server.public).await?;
            Ok::<_, DataServerError>((manifest, internal, public))
        };
        let opened = ctx.run_until_cancelled(opening).await;
        let (manifest, internal, public) = opened.ok_or(DataServerError::Cancelled)??;
        let validate_authority = config.feature_flags.is_authority_validation_enabled();
        let metric_options = config.observability.metric.clone();
        let data_slots = config.server.cores().get();

        let panicked = FirstPanic::default();
        let bridge = SlotBridge::<CtlSlot<Director<F, R>>, DataSlot<Director<F, R>>>::new();
        let (assignments, latest) = oxia_async::watch();
        let slot_config = SlotConfig::new(config, fs, new_rpc, latest, Arc::clone(&panicked));
        let (data_ctx, ctl_ctx) = (ctx.clone(), ctx.clone());
        let mut data = Slots::new("data", data_slots)
            .mailbox(move |_: SlotContext| DataSlot::new(data_ctx.clone(), &slot_config))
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
            .mailbox(move |_: SlotContext| CtlSlot::new(ctl_ctx, data_slots, manifest, assignments))
            .bridge(&bridge)
            .serve();

        let started = async {
            wait_started(&ctx, &data, &ctl, standalone).await?;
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
        let slots = ServerSlots {
            data,
            ctl,
            panicked,
        };
        let metrics = match started {
            Ok(metrics) => metrics,
            Err(error) => {
                // Shards may still open: that ends too
                ctx.cancel();
                slots.close().await?;
                return Err(error);
            }
        };
        // The public one, and the internal one if the server has it
        let addresses = slots.data.local_addrs();
        // As Go: some tests wait for this line of a server in a container
        for (name, address) in ["public", "internal"].iter().zip(&addresses) {
            tracing::info!(grpc_server = name, bind_address = %address, "Started Grpc server");
        }
        let port = |server: usize| addresses.get(server).map_or(0, SocketAddr::port);
        Ok(RunningServer {
            public_port: port(0),
            internal_port: port(1),
            slots,
            metrics,
        })
    }
}

impl<F, R> fmt::Debug for Server<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Server")
            .field("config", &self.config)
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
/// cancelled first, as a task of a slot that panics does too.
pub(super) async fn wait_started<D: ShardDirector + 'static>(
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

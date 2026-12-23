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
use std::future::poll_fn;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use grpc_compio::BoxError;
use grpc_compio::routing::RouteRequest;
use grpc_compio::server::{
    Router, ServerBridge, Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle,
};
use grpc_compio::transport;
use oxia_auth::oidc::http::HttpClient;
use oxia_auth::{AuthOptions, AuthenticationProvider, new_authentication_provider};
use oxia_db::kvstore::{self, StoreEnv};
use oxia_dscp::control_slot::{ControlSlot, Data, StandaloneError, StandaloneShards};
use oxia_dsdp::ChecksumScheduler;
use oxia_dsdp::assignment::ShardAssignmentsDispatcher;
use oxia_dsdp::controller::shard_director::ShardDirector;
use oxia_dsdp::slot::{DataSlot, InstanceId};
use oxia_logging::reconfigure_logger;
use oxia_metrics::{self as metric, PrometheusMetrics};
use oxia_rpc::grpc_server::{into_router, server};
use oxia_rt::{JoinHandle, Runtime};
use oxia_stream::method;
use oxia_tls::rustls::ServerConfig;
use oxia_wal::{self as wal, TrimmerOptions};
use roble::{FileFs, Fs};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::watch;

use super::error::{SlotError, StartError};
use crate::manifest::Manifest;
use crate::option::{Options, PortOptions};
use crate::router::service::{ControlService, InternalService, PublicService};
use crate::router::{Placed, route_internal_call, route_public_call};
use crate::rpc::rpc_provider::{ReplicationRpc, ReplicationRpcProvider};

/// A data server, which serves until it is closed: its data slots, its control
/// slot, and the server of the metrics.
///
/// Dropped, it closes, which nothing waits for.
#[derive(Debug)]
pub struct Server<F: Fs + 'static = FileFs, R: ReplicationRpc + 'static = ReplicationRpcProvider> {
    data: SlotsHandle<Data<F, R>>,
    control: SlotHandle<ControlSlot<F, R>>,
    /// What a slot says before it fails.
    failures: UnboundedReceiver<Failure>,
    /// Whether each set of slots has ended: its handle says so once.
    ended: Ended,
    /// Why the server stopped by itself, until someone hears it.
    stopped: Option<SlotError>,
    public_port: u16,
    internal_port: u16,
    metrics: Option<PrometheusMetrics>,
    /// Applies the changes of the options.
    options: Option<JoinHandle<()>>,
}

#[derive(Debug, Default)]
struct Ended {
    data: bool,
    control: bool,
}

#[derive(Debug)]
enum Failure {
    /// A task of a slot panicked.
    Panicked(SlotError),
    /// The shards of a standalone server don't lead.
    Standalone(StandaloneError),
}

/// A port of the server.
#[derive(Clone)]
struct Port {
    address: SocketAddr,
    tls: Option<Arc<ServerConfig>>,
    authentication: AuthOptions,
}

impl Server {
    /// Starts a data server with `options`, as Go's `New`, and returns once
    /// every slot serves. It must be called on a runtime of compio's.
    ///
    /// # Errors
    ///
    /// If the options are refused; if the `MANIFEST` can't be opened, if the
    /// TLS or the authentication of a port can't be configured, if a port
    /// can't be bound, or if a slot fails as it starts. What the server
    /// started has then ended, and its ports are free.
    pub async fn start(options: Options) -> Result<Server, StartError> {
        Server::start_on(options, FileFs).await
    }

    /// Starts a standalone server with `options`, as Go's `NewStandalone`: it
    /// serves no internal port and keeps no `MANIFEST`, and leads `shards`
    /// itself, before it serves its public port.
    ///
    /// # Errors
    ///
    /// Those of [`start`](Self::start), and [`StartError::Standalone`].
    pub(crate) async fn start_standalone(
        options: Options,
        shards: StandaloneShards,
    ) -> Result<Server, StartError> {
        let rpc = |runtime: &Runtime, _: Box<dyn Fn() -> String>| {
            ReplicationRpcProvider::new(runtime.clone(), None, String::new)
        };
        Server::start_slots(options, FileFs, Some(shards), rpc).await
    }
}

impl<F: Fs + Clone + Send + Sync + 'static> Server<F> {
    /// Starts a data server, as [`start`](Server::start), whose `MANIFEST`,
    /// databases and logs are on `fs`, such as the disk of a simulation.
    ///
    /// # Errors
    ///
    /// Those of [`start`](Server::start).
    pub async fn start_on(options: Options, fs: F) -> Result<Self, StartError> {
        let tls = options.replication.tls.try_into_client_tls_conf()?;
        let rpc = move |runtime: &Runtime, instance_id: Box<dyn Fn() -> String>| {
            ReplicationRpcProvider::new(runtime.clone(), tls.clone(), instance_id)
        };
        Server::start_slots(options, fs, None, rpc).await
    }
}

impl<F: Fs + Clone + Send + Sync + 'static, R: ReplicationRpc + 'static> Server<F, R> {
    /// Starts a data server, as [`start_on`](Server::start_on), whose leaders
    /// call their followers through the provider that `new_rpc` makes on each
    /// data slot, as Go's `NewWithGrpcProvider` takes its
    /// `ReplicationRpcProvider`: from the slot's runtime, and a function that
    /// gives the id of the instance that the server is bound to, empty until
    /// the slot knows it.
    ///
    /// # Errors
    ///
    /// Those of [`start`](Server::start).
    pub async fn start_with_rpc(
        options: Options,
        fs: F,
        new_rpc: impl Fn(&Runtime, Box<dyn Fn() -> String>) -> Rc<R> + Send + Sync + 'static,
    ) -> Result<Self, StartError> {
        Server::start_slots(options, fs, None, new_rpc).await
    }

    async fn start_slots(
        mut options: Options,
        fs: F,
        standalone: Option<StandaloneShards>,
        new_rpc: impl Fn(&Runtime, Box<dyn Fn() -> String>) -> Rc<R> + Send + Sync + 'static,
    ) -> Result<Self, StartError> {
        options.fill_defaults();
        options.validate()?;
        // Go configures and binds the internal port first
        let (manifest, internal) = if standalone.is_some() {
            (None, None)
        } else {
            let dir: &Path = &options.storage.database.dir;
            let manifest = Manifest::open(fs.clone(), dir).await?;
            let internal = Port::new("internal", &options.server.internal).await?;
            (Some(manifest), Some(internal))
        };
        let public = Port::new("public", &options.server.public).await?;
        let metric_options = options.observability.metric.clone();
        let validate_authority = options.feature_flags.is_authority_validation_enabled();
        let data_slots = options.server.cores().get();

        let (failed, failures) = unbounded_channel();
        let mail = SlotBridge::<ControlSlot<F, R>, Data<F, R>>::new();
        // The calls of the coordinator for the whole server come to the
        // internal port, and cross to the control slot, whose server has no
        // address
        let calls = ServerBridge::new().label("data-to-control");

        let panicked = failed.clone();
        let link = standalone.map(|_| calls.clone());
        let mut data = Slots::new("data", data_slots)
            .mailbox(move |slot: SlotContext| {
                let (name, panicked) = (format!("data-{}", slot.id()), panicked.clone());
                let runtime = Runtime::compio_reporting(move |message| {
                    let error = SlotError::Panicked {
                        slot: name,
                        message,
                    };
                    let _ = panicked.send(Failure::Panicked(error));
                });
                data_slot(&slot, &runtime, &options, &fs, &new_rpc)
            })
            .bridge(&mail)
            .add_server(move |slot| {
                public_server(slot, public.clone(), validate_authority, link.clone())
            });
        if let Some(internal) = internal {
            let calls = calls.clone();
            data =
                data.add_server(move |slot| internal_server(slot, internal.clone(), calls.clone()));
        }
        let data = data.serve();
        let control = Slot::new("control")
            .mailbox(move |_: SlotContext| {
                let count = u32::try_from(data_slots).expect("a server has a few slots");
                ControlSlot::<F, R>::new(count, manifest)
            })
            .bridge(&mail)
            .add_server(move |slot: SlotContext<ControlSlot<F, R>>| async move {
                if let Some(shards) = standalone {
                    let led = ControlSlot::init_standalone(&slot, shards).await;
                    if let Err(error) = led {
                        let message = error.to_string();
                        let _ = failed.send(Failure::Standalone(error));
                        return Err(BoxError::from(message));
                    }
                }
                let server = server(&Runtime::compio(), None, None).bridge(&calls);
                Ok(into_router(server, Rc::new(ControlService::new(slot))))
            })
            .serve();

        let mut server = Server {
            data,
            control,
            failures,
            ended: Ended::default(),
            stopped: None,
            public_port: 0,
            internal_port: 0,
            metrics: None,
            options: None,
        };
        if let Err(error) = server.ready().await {
            server.stop().await;
            // The slot that failed may have said why
            return Err(match server.failures.try_recv() {
                Ok(Failure::Standalone(error)) => error.into(),
                Ok(Failure::Panicked(error)) => error.into(),
                Err(_) => SlotError::from(error).into(),
            });
        }
        let ports = server.data.local_addrs();
        let port = |server: usize| ports.get(server).map_or(0, SocketAddr::port);
        (server.public_port, server.internal_port) = (port(0), port(1));
        if metric_options.is_enabled() {
            let tls = metric_options.tls.try_into_server_tls_conf();
            let started = tls.map_err(StartError::from).and_then(|tls| {
                let address = &metric_options.bind_address;
                PrometheusMetrics::start(address, tls).map_err(StartError::from)
            });
            match started {
                Ok(metrics) => server.metrics = Some(metrics),
                Err(error) => {
                    // What stops a slot matters less than why the start failed
                    let _ = server.close().await;
                    return Err(error);
                }
            }
        }
        Ok(server)
    }

    /// Waits until every slot serves, or one fails: either set may fail while
    /// the other waits for it.
    async fn ready(&self) -> Result<(), transport::Error> {
        let (mut data, mut control) = (pin!(self.data.ready()), pin!(self.control.ready()));
        let (mut data_ready, mut control_ready) = (false, false);
        poll_fn(|cx| {
            if !data_ready && let Poll::Ready(ready) = data.as_mut().poll(cx) {
                ready?;
                data_ready = true;
            }
            if !control_ready && let Poll::Ready(ready) = control.as_mut().poll(cx) {
                ready?;
                control_ready = true;
            }
            if data_ready && control_ready {
                return Poll::Ready(Ok(()));
            }
            Poll::Pending
        })
        .await
    }

    /// The port that the public port listens on, as Go's `PublicPort`.
    #[must_use]
    pub fn public_port(&self) -> u16 {
        self.public_port
    }

    /// The port that the internal port listens on, as Go's `InternalPort`: 0
    /// in a standalone server, which has none.
    #[must_use]
    pub fn internal_port(&self) -> u16 {
        self.internal_port
    }

    /// The port that the metrics are served on, if they are.
    #[must_use]
    pub fn metrics_port(&self) -> Option<u16> {
        self.metrics.as_ref().map(PrometheusMetrics::port)
    }

    /// Applies the changes of the options that `options` holds, as Go's
    /// `NewWithOptionsWatch`, that the server can while it runs: the level of
    /// the logs. The others apply once it starts again.
    pub fn watch_options(&mut self, options: watch::Receiver<Options>) {
        self.options = Some(Runtime::compio().spawn(apply_changes(options)));
    }

    /// Waits until the server stops by itself, if it does, and returns why: it
    /// takes a bug, such as a panic. It doesn't close in order then: every
    /// slot stops at once.
    pub async fn failed(&mut self) -> SlotError {
        if self.stopped.is_none() {
            let error = poll_fn(|cx| self.poll_failed(cx)).await;
            tracing::error!(%error, "The data server stopped");
            self.stopped = Some(error);
        }
        // Kept meanwhile: the close returns it if no one waits here any more
        self.stop().await;
        self.stopped.take().expect("set above")
    }

    fn poll_failed(&mut self, cx: &mut Context<'_>) -> Poll<SlotError> {
        if let Poll::Ready(Some(Failure::Panicked(error))) = self.failures.poll_recv(cx) {
            return Poll::Ready(error);
        }
        match self.poll_ended(cx) {
            Err(error) => Poll::Ready(error.into()),
            Ok(_) => Poll::Pending,
        }
    }

    /// Whether both sets of slots have ended, or the error that one ended
    /// with.
    fn poll_ended(&mut self, cx: &mut Context<'_>) -> Result<bool, transport::Error> {
        if !self.ended.data
            && let Poll::Ready(ended) = Pin::new(&mut self.data).poll(cx)
        {
            self.ended.data = true;
            ended?;
        }
        if !self.ended.control
            && let Poll::Ready(ended) = Pin::new(&mut self.control).poll(cx)
        {
            self.ended.control = true;
            ended?;
        }
        Ok(self.ended.data && self.ended.control)
    }

    /// Waits until both sets of slots have ended, and returns the first error.
    async fn ended(&mut self) -> Result<(), transport::Error> {
        let mut first = Ok(());
        poll_fn(|cx| {
            loop {
                match self.poll_ended(cx) {
                    Ok(true) => return Poll::Ready(()),
                    Ok(false) => return Poll::Pending,
                    Err(error) if first.is_ok() => first = Err(error),
                    Err(_) => {}
                }
            }
        })
        .await;
        first
    }

    /// Closes the server, as Go's `Close`, and waits until every slot has
    /// stopped. Each data slot closes its assignments and its shards, then the
    /// public port and the internal one wait for the calls left. The control
    /// slot ends the streams of the coordinator, which hold the internal port,
    /// meanwhile.
    ///
    /// # Errors
    ///
    /// Why a slot stopped before the close, or in the middle of it.
    pub async fn close(mut self) -> Result<(), SlotError> {
        drop(self.options.take());
        self.data.shutdown();
        self.control.shutdown();
        let ended = self.ended().await.map_err(SlotError::from);
        match (self.stopped.take(), self.failures.try_recv()) {
            (Some(error), _) | (None, Ok(Failure::Panicked(error))) => Err(error),
            _ => ended,
        }
    }

    /// Stops every slot at once, and waits for them.
    async fn stop(&mut self) {
        self.data.shutdown_with_grace(Duration::ZERO);
        self.control.shutdown_with_grace(Duration::ZERO);
        let _ = self.ended().await;
    }
}

impl Port {
    /// The port `name` of `options`, which no other server has.
    async fn new(name: &str, options: &PortOptions) -> Result<Self, StartError> {
        Ok(Port {
            tls: options.tls.try_into_server_tls_conf()?,
            authentication: options.auth.clone(),
            address: oxia_http::resolve(name, &options.bind_address).await?,
        })
    }

    /// The server of the port on the data slot of `runtime`.
    async fn server(self, runtime: &Runtime) -> Result<transport::Server, BoxError> {
        let mut provider: Option<Rc<dyn AuthenticationProvider>> = None;
        if self.authentication.is_enabled() {
            let (client, options) = (HttpClient::system(), &self.authentication);
            let made = new_authentication_provider(runtime, &client, options).await;
            let made = made.inspect_err(|error| {
                tracing::error!(?options, %error, "Failed to init authentication provider");
            })?;
            provider = Some(Rc::from(made as Box<dyn AuthenticationProvider>));
        }
        Ok(server(runtime, self.tls, provider).listen(self.address))
    }
}

/// The state of a data slot, `slot`, with the storage of `options` on `fs`.
fn data_slot<F: Fs + Clone + 'static, R: ReplicationRpc + 'static>(
    slot: &SlotContext,
    runtime: &Runtime,
    options: &Options,
    fs: &F,
    new_rpc: impl Fn(&Runtime, Box<dyn Fn() -> String>) -> Rc<R>,
) -> Data<F, R> {
    let storage = &options.storage;
    let cache_size_mb = usize::try_from(storage.database.read_cache_size_mb).unwrap_or(0);
    let kv_factory = kvstore::Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        kvstore::FactoryOptions {
            data_dir: storage.database.dir.clone(),
            cache_size_mb: (cache_size_mb / slot.count() as usize).max(1),
            // The log of the shard holds the writes
            use_wal: false,
            sync_data: false,
        },
    )
    .notifications_retention(storage.notification.retention.to_duration())
    .meter_provider(Arc::new(metric::meter_provider().clone()));
    let wal_factory = wal::Factory::new(
        fs.clone(),
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: storage.wal.dir.clone(),
            log: wal::Options {
                sync_data: storage.wal.is_sync_enabled(),
                ..wal::Options::default()
            },
            trimmer: TrimmerOptions {
                retention: storage.wal.retention.to_duration(),
                ..TrimmerOptions::default()
            },
        },
    );
    let instance_id = InstanceId::default();
    let named = Rc::clone(&instance_id);
    let named = move || named.get().cloned().unwrap_or_default();
    let assignments = Rc::new(ShardAssignmentsDispatcher::new());
    let director = ShardDirector::new(
        runtime.clone(),
        Rc::new(kv_factory),
        wal_factory,
        new_rpc(runtime, Box::new(named)),
        Rc::<ShardAssignmentsDispatcher>::clone(&assignments),
    );
    let interval = options.scheduler.checksum.interval.to_duration();
    if !interval.is_zero() {
        let scheduler = ChecksumScheduler::new(runtime.clone(), interval, &director);
        runtime.spawn(scheduler.run()).detach();
    }
    DataSlot::new(director, assignments, instance_id)
}

/// The server of the public port on `slot`. In a standalone server, it waits
/// for the assignments, which come once the shards lead, and has the `link` of
/// the control slot, which no call crosses.
async fn public_server<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot: SlotContext<Data<F, R>>,
    port: Port,
    validate_authority: bool,
    link: Option<ServerBridge>,
) -> Result<Router, BoxError> {
    let mut server = port.server(slot.local().director().runtime()).await?;
    if let Some(link) = &link {
        let assignments = slot.local().assignments();
        while !assignments.initialized() {
            assignments.changed().await;
        }
        server = server.bridge(link);
    }
    let routed = slot.clone();
    let server = server.route_by(
        Placed::new(slot.clone(), method::Port::Public),
        move |request: &RouteRequest<'_>| {
            route_public_call(routed.local(), validate_authority, request)
        },
    );
    let service = PublicService::new(slot, validate_authority);
    Ok(into_router(server, Rc::new(service)))
}

/// The server of the internal port on `slot`, whose calls for the whole server
/// cross `link`.
async fn internal_server<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot: SlotContext<Data<F, R>>,
    port: Port,
    link: ServerBridge,
) -> Result<Router, BoxError> {
    let routed = slot.clone();
    let server = port.server(slot.local().director().runtime()).await?;
    let server = server
        .route_by(
            Placed::new(slot.clone(), method::Port::Internal),
            move |request: &RouteRequest<'_>| route_internal_call(routed.local(), request),
        )
        .bridge(&link);
    Ok(into_router(server, Rc::new(InternalService::new(slot))))
}

/// Applies the changes of `options` that the server can while it runs, as
/// Go's `backgroundHandleConfChange`, until no more can come.
async fn apply_changes(mut options: watch::Receiver<Options>) {
    while options.changed().await.is_ok() {
        let log = options.borrow_and_update().observability.log.clone();
        tracing::info!("configuration options has changed. processing the dynamic updates.");
        if reconfigure_logger(&log) {
            tracing::info!(options = ?log, "reconfigured log options");
        }
    }
}

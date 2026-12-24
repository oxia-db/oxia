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

//! What a data server starts: its slots, the state of each data slot, and the
//! gRPC servers of its ports.

use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;

use fanwal::{Buffer, Permits};
use grpc_compio::BoxError;
use grpc_compio::server::{
    self, Router, Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle,
};
use grpc_compio::transport;
use oxia_auth::oidc::http::HttpClient;
use oxia_auth::{AuthOptions, AuthenticationProvider, new_authentication_provider};
use oxia_config::MetricOptions;
use oxia_db::kvstore::{self, StoreEnv};
use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_dsapi::error::LeadError;
use oxia_dsapi::server::{build_server, resolve};
use oxia_dscp::error::StandaloneError;
use oxia_dscp::manifest::Manifest;
use oxia_dscp::slots::{CtlMessage, CtlSlot, Data, StandaloneShards};
use oxia_dsdp::ChecksumScheduler;
use oxia_dsdp::controller::shard_director::ShardDirector;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_dsdp::slots::{DataSlot, InstanceId};
use oxia_dsdp::wal::{WalFactory, WalOptions};
use oxia_metrics::{self as metric, PrometheusMetrics};
use oxia_rt::Runtime;
use oxia_tls::rustls::ServerConfig;
use roble::Fs;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::oneshot;

use super::server::Server;
use crate::error::{SlotError, StartError};
use crate::option::{Options, PortOptions, StorageOptions};
use crate::service::{
    AuthorityCheck, InstanceCheck, Placed, internal_routes, public_routes, route_call,
};

impl<F: Fs + Clone + Send + Sync + 'static, R: ReplicationRpc + 'static> Server<F, R> {
    pub(super) async fn bootstrap(
        mut options: Options,
        fs: F,
        standalone: Option<StandaloneShards>,
        new_rpc: impl Fn(&Runtime, Box<dyn Fn() -> String>) -> Rc<R> + Send + Sync + 'static,
    ) -> Result<Self, StartError> {
        warn_ignored_wal_options(&options.storage.wal);
        options.fill_defaults();
        options.validate()?;
        let permits = wal_permits(&options.storage.wal);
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
        let mut data = Slots::new("data", data_slots)
            .mailbox(move |slot_ctx: SlotContext| {
                let (slot, panicked) = (format!("data-{}", slot_ctx.id()), panicked.clone());
                let runtime = Runtime::compio_reporting(move |message| {
                    let _ = panicked.send(SlotError::Panicked { slot, message });
                });
                build_data_slot(&runtime, &options, &fs, &permits, &new_rpc)
            })
            .bridge(&bridge)
            // They close in this order, as Go's
            .add_server(move |slot_ctx| {
                let port = public.clone();
                build_public_server(slot_ctx, port, validate_authority, standalone.is_some())
            });
        if let Some(internal) = internal {
            data =
                data.add_server(move |slot_ctx| build_internal_server(slot_ctx, internal.clone()));
        }
        let data = data.serve();
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| CtlSlot::<F, R>::new(data_slots, manifest))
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
}

/// Waits until every slot serves, and the `standalone` shards lead, if there
/// are any, or until a slot fails, or one of its tasks.
async fn wait_started<F: Fs + 'static, R: ReplicationRpc + 'static>(
    data: &SlotsHandle<Data<F, R>>,
    ctl: &SlotHandle<CtlSlot<F, R>>,
    panics: &mut UnboundedReceiver<SlotError>,
    standalone: Option<StandaloneShards>,
) -> Result<(), StartError> {
    let mut started = pin!(async {
        if let Some(shards) = standalone {
            lead_standalone(ctl, shards).await?;
        }
        let ready = wait_ready(data, ctl).await;
        Ok(ready.map_err(SlotError::from)?)
    });
    poll_fn(|cx| {
        if let Poll::Ready(Some(panicked)) = panics.poll_recv(cx) {
            return Poll::Ready(Err(panicked.into()));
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
) -> Result<(), LeadError> {
    let (reply, led) = oneshot::channel();
    // Fails, as the answer then does, if the ctl slot has stopped
    let _ = ctl.mailbox().mail(CtlMessage::Lead { shards, reply }).await;
    match led.await {
        Ok(Err(StandaloneError::Lead(error))) => Err(error),
        // Of a slot that stopped, the wait for the slots says why
        Ok(Ok(()) | Err(StandaloneError::Stopped)) | Err(_) => Ok(()),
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
async fn start_metrics(options: &MetricOptions) -> Result<Option<PrometheusMetrics>, StartError> {
    if !options.is_enabled() {
        return Ok(None);
    }
    let tls = options.tls.try_into_server_tls_conf()?;
    let address = resolve("metrics", &options.bind_address).await?;
    Ok(Some(PrometheusMetrics::start(address, tls).await?))
}

/// A port of the server.
#[derive(Clone)]
struct Port {
    address: SocketAddr,
    tls: Option<Arc<ServerConfig>>,
    authentication: AuthOptions,
}

impl Port {
    /// The port `name` of `options`, which no other server has.
    async fn new(name: &str, options: &PortOptions) -> Result<Self, StartError> {
        Ok(Port {
            tls: options.tls.try_into_server_tls_conf()?,
            authentication: options.auth.clone(),
            address: resolve(name, &options.bind_address).await?,
        })
    }

    /// The server of the port on the data slot of `runtime`.
    async fn build_server(self, runtime: &Runtime) -> Result<server::Server, BoxError> {
        let mut provider: Option<Rc<dyn AuthenticationProvider>> = None;
        if self.authentication.is_enabled() {
            let (client, options) = (HttpClient::system(), &self.authentication);
            let made = new_authentication_provider(runtime, &client, options).await;
            let made = made.inspect_err(|error| {
                tracing::error!(?options, %error, "Failed to init authentication provider");
            })?;
            provider = Some(Rc::from(made as Box<dyn AuthenticationProvider>));
        }
        Ok(build_server(runtime, self.tls, provider).listen(self.address))
    }
}

/// The state of a data slot with the storage of `options` on `fs`.
fn build_data_slot<F: Fs + Clone + 'static, R: ReplicationRpc + 'static>(
    runtime: &Runtime,
    options: &Options,
    fs: &F,
    permits: &Permits,
    new_rpc: impl Fn(&Runtime, Box<dyn Fn() -> String>) -> Rc<R>,
) -> Data<F, R> {
    let instance_id = InstanceId::default();
    let known = Rc::clone(&instance_id);
    let rpc = new_rpc(
        runtime,
        Box::new(move || known.get().cloned().unwrap_or_default()),
    );
    let assignments = Rc::new(ShardAssignmentsDispatcher::new());
    let slots = options.server.cores().get();
    let director = new_director(
        runtime,
        fs,
        &options.storage,
        slots,
        permits,
        &rpc,
        &assignments,
    );
    let interval = options.scheduler.checksum.interval.to_duration();
    if !interval.is_zero() {
        let scheduler = ChecksumScheduler::new(runtime.clone(), interval, &director);
        runtime.spawn(scheduler.run()).detach();
    }
    DataSlot::new(director, assignments, instance_id)
}

/// The director of the shards of a data slot on `runtime`, one of `slots`, with
/// the `storage` options on `fs`, whose leaders call their followers through
/// `rpc`.
fn new_director<F: Fs + Clone + 'static, R: ReplicationRpc + 'static>(
    runtime: &Runtime,
    fs: &F,
    storage: &StorageOptions,
    slots: usize,
    permits: &Permits,
    rpc: &Rc<R>,
    assignments: &Rc<ShardAssignmentsDispatcher>,
) -> Rc<ShardDirector<F, R>> {
    let cache_size_mb = usize::try_from(storage.database.read_cache_size_mb).unwrap_or(0);
    let kv_factory = kvstore::Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        kvstore::FactoryOptions {
            data_dir: storage.database.dir.clone(),
            cache_size_mb: (cache_size_mb / slots).max(1),
            // The log of the shard holds the writes
            use_wal: false,
            sync_data: false,
        },
    )
    .notifications_retention(storage.notification.retention.to_duration())
    .meter_provider(Arc::new(metric::meter_provider().clone()));
    let wal_factory = WalFactory::new(
        WalOptions {
            base_dir: storage.wal.dir.clone(),
            ..WalOptions::default()
        },
        slot_buffer(permits),
    );
    ShardDirector::new(
        runtime.clone(),
        Rc::new(kv_factory),
        Rc::new(wal_factory),
        Rc::clone(rpc),
        Rc::<ShardAssignmentsDispatcher>::clone(assignments),
    )
}

/// The server of the public port on a data slot. In a standalone server, it
/// waits for the assignments, which come once the shards lead.
async fn build_public_server<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: SlotContext<Data<F, R>>,
    port: Port,
    validate: bool,
    is_standalone: bool,
) -> Result<Router, BoxError> {
    let assignments = Rc::clone(slot_ctx.local().assignments());
    while is_standalone && !assignments.initialized() {
        assignments.changed().await;
    }
    let server = port
        .build_server(slot_ctx.local().director().runtime())
        .await?;
    let check = AuthorityCheck {
        assignments,
        validate,
    };
    Ok(server
        .route_by(Placed(slot_ctx.clone()), route_call)
        .layer(check)
        .add_routes(public_routes(&slot_ctx)))
}

/// The server of the internal port on a data slot.
async fn build_internal_server<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: SlotContext<Data<F, R>>,
    port: Port,
) -> Result<Router, BoxError> {
    let server = port
        .build_server(slot_ctx.local().director().runtime())
        .await?;
    let routes = internal_routes(&slot_ctx);
    Ok(server
        .route_by(Placed(slot_ctx.clone()), route_call)
        .layer(InstanceCheck { slot_ctx })
        .add_routes(routes))
}

/// Warns of the options of the logs that a Rust data server takes, as Go's,
/// and ignores, when they ask for another behaviour than its own: every write
/// of a log waits for the disk, and a log removes its oldest segment once the
/// database applied it.
pub(super) fn warn_ignored_wal_options(wal: &crate::option::WalOptions) {
    if wal.sync == Some(false) {
        tracing::warn!("storage.wal.sync is ignored: every write of the wal waits for the disk");
    }
    let default = oxia_config::Duration::from_secs(60 * 60);
    if wal.retention != oxia_config::Duration::ZERO && wal.retention != default {
        tracing::warn!(
            retention = ?wal.retention.to_duration(),
            "storage.wal.retention is ignored: the wal removes a segment once it is applied, \
             and a follower further behind gets a snapshot"
        );
    }
}

/// The memory that the logs of the server cache their entries in.
pub(super) fn wal_permits(wal: &crate::option::WalOptions) -> Permits {
    let mib = usize::try_from(wal.cache_size_mb).unwrap_or(0);
    Permits::new(mib.saturating_mul(1024 * 1024))
}

/// The buffer of the logs of a data slot, over the server's `permits`: with
/// the minimum that fanwal reserves for it when the permits have room, and
/// none otherwise.
pub(super) fn slot_buffer(permits: &Permits) -> Buffer {
    match Buffer::new(permits) {
        Ok(buffer) => buffer,
        Err(error) => {
            tracing::warn!(%error, "The wal cache is too small to reserve memory for each core");
            Buffer::builder(permits)
                .min(0)
                .build()
                .expect("a buffer without a minimum takes nothing from its permits")
        }
    }
}

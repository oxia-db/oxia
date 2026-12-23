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
use std::path::Path;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;

use grpc_compio::BoxError;
use grpc_compio::server::{
    Router, Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle,
};
use grpc_compio::transport;
use oxia_auth::oidc::http::HttpClient;
use oxia_auth::{AuthOptions, AuthenticationProvider, new_authentication_provider};
use oxia_db::kvstore::{self, StoreEnv};
use oxia_dscp::health::HealthService;
use oxia_dscp::slots::{CtlMessage, CtlSlot, Data, StandaloneError, StandaloneShards};
use oxia_dsdp::ChecksumScheduler;
use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_dsapi::headers::MAX_GRPC_FRAME_SIZE;
use oxia_dsapi::server::{Guarded, build_server, resolve};
use oxia_dsdp::controller::shard_director::ShardDirector;
use oxia_dsdp::slots::{DataSlot, InstanceId};
use oxia_metrics as metric;
use oxia_proto::services::health::health_server::HealthServer;
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordinationServer;
use oxia_proto::services::replication::oxia_log_replication_server::OxiaLogReplicationServer;
use oxia_proto::services::{compat, health, replication, v1};
use oxia_rt::Runtime;
use oxia_tls::rustls::ServerConfig;
use oxia_wal::{self as wal, TrimmerOptions};
use roble::Fs;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;

use super::error::{SlotError, StartError};
use super::server::{Failure, Server};
use crate::manifest::Manifest;
use crate::option::{Options, PortOptions};
use crate::service::{
    AuthorityGuard, ClientService, CoordinationService, InstanceGuard, Placed, ReplicationService,
    route_call,
};
use crate::rpc::rpc_provider::ReplicationRpc;

/// A port of the server.
#[derive(Clone)]
struct Port {
    address: SocketAddr,
    tls: Option<Arc<ServerConfig>>,
    authentication: AuthOptions,
}

impl<F: Fs + Clone + Send + Sync + 'static, R: ReplicationRpc + 'static> Server<F, R> {
    /// Starts the slots, and the server of the metrics once they serve.
    pub(super) async fn bootstrap(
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
            let internal = Port::new("internal gRPC", &options.server.internal).await?;
            (Some(manifest), Some(internal))
        };
        let public = Port::new("public gRPC", &options.server.public).await?;
        let metric_options = options.observability.metric.clone();
        let validate_authority = options.feature_flags.is_authority_validation_enabled();
        let data_slots = options.server.cores().get();

        let (failed, failures) = unbounded_channel();
        let mail = SlotBridge::<CtlSlot<F, R>, Data<F, R>>::new();
        let is_standalone = standalone.is_some();
        let mut data = Slots::new("data", data_slots)
            .mailbox(move |slot_ctx: SlotContext| {
                let (name, panicked) = (format!("data-{}", slot_ctx.id()), failed.clone());
                let runtime = Runtime::compio_reporting(move |message| {
                    let error = SlotError::Panicked {
                        slot: name,
                        message,
                    };
                    let _ = panicked.send(Failure::Panicked(error));
                });
                build_data_slot(&slot_ctx, &runtime, &options, &fs, &new_rpc)
            })
            .bridge(&mail)
            .add_server(move |slot| {
                build_public_server(slot, public.clone(), validate_authority, is_standalone)
            });
        if let Some(internal) = internal {
            data = data.add_server(move |slot| {
                build_internal_server(slot, internal.clone())
            });
        }
        let data = data.serve();
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| CtlSlot::<F, R>::new(data_slots, manifest))
            .bridge(&mail)
            .serve();

        let ready = match standalone {
            // The public port waits for them
            Some(shards) => lead_standalone(&ctl, shards).await,
            None => Ok(()),
        };
        let ready = match ready {
            Ok(()) => wait_ready(&data, &ctl).await.map_err(StartError::from),
            Err(error) => Err(error.into()),
        };
        let ports = data.local_addrs();
        let port = |server: usize| ports.get(server).map_or(0, SocketAddr::port);
        let mut server = Server {
            data: Some(data),
            ctl: Some(ctl),
            failures,
            stopped: None,
            public_port: port(0),
            internal_port: port(1),
            metrics: None,
            options: None,
        };
        if let Err(error) = ready {
            server.stop().await;
            // The slot that failed may have said why
            return Err(match server.failures.try_recv() {
                Ok(Failure::Panicked(error)) => error.into(),
                Err(_) => error,
            });
        }
        if metric_options.is_enabled() {
            let started = async {
                let tls = metric_options.tls.try_into_server_tls_conf()?;
                let address = resolve("metrics", &metric_options.bind_address).await?;
                let served = metric::serve(address, tls).await;
                Ok(served.map_err(SlotError::from)?)
            };
            match started.await {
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
    async fn build_server(self, runtime: &Runtime) -> Result<transport::Server, BoxError> {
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
    slot_ctx: &SlotContext,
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
            cache_size_mb: (cache_size_mb / slot_ctx.count() as usize).max(1),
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

/// Has the data slots of a standalone server lead `shards`.
async fn lead_standalone<F: Fs + 'static, R: ReplicationRpc + 'static>(
    ctl: &SlotHandle<CtlSlot<F, R>>,
    shards: StandaloneShards,
) -> Result<(), StandaloneError> {
    let (reply, led) = oneshot::channel();
    // Fails, as the answer then does, if the ctl slot has stopped
    let _ = ctl.mailbox().mail(CtlMessage::Lead { shards, reply }).await;
    led.await.unwrap_or(Err(StandaloneError::Stopped))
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
    let server = port.build_server(slot_ctx.local().director().runtime()).await?;
    let service = v1::oxia_client_server::OxiaClientServer::new(ClientService::new(slot_ctx.clone()))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    let guard = || AuthorityGuard {
        assignments: Rc::clone(&assignments),
        validate,
    };
    // The clients that know `OxiaClient` by its former name
    let former = compat::oxia_client_server::OxiaClientServer::new(ClientService::new(slot_ctx.clone()))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    metric::grpc::register(v1::oxia_client_server::SERVICE_NAME);
    metric::grpc::register(compat::oxia_client_server::SERVICE_NAME);
    metric::grpc::register(health::health_server::SERVICE_NAME);
    Ok(server
        .route_by(Placed::new(slot_ctx.clone()), route_call)
        .add_service(Guarded::new(service, guard()))
        .add_service(Guarded::new(former, guard()))
        .add_service(HealthServer::new(HealthService::new(assignments))))
}

/// The server of the internal port on a data slot.
async fn build_internal_server<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: SlotContext<Data<F, R>>,
    port: Port,
) -> Result<Router, BoxError> {
    let server = port.build_server(slot_ctx.local().director().runtime()).await?;
    let coordination = OxiaCoordinationServer::new(CoordinationService::new(slot_ctx.clone()))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    let replication = OxiaLogReplicationServer::new(ReplicationService::new(slot_ctx.clone()))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    let health = HealthService::new(Rc::clone(slot_ctx.local().assignments()));
    let guard = || InstanceGuard {
        slot_ctx: slot_ctx.clone(),
    };
    metric::grpc::register(replication::oxia_coordination_server::SERVICE_NAME);
    metric::grpc::register(replication::oxia_log_replication_server::SERVICE_NAME);
    metric::grpc::register(health::health_server::SERVICE_NAME);
    Ok(server
        .route_by(Placed::new(slot_ctx.clone()), route_call)
        .add_service(Guarded::new(coordination, guard()))
        .add_service(Guarded::new(replication, guard()))
        .add_service(Guarded::new(HealthServer::new(health), guard())))
}

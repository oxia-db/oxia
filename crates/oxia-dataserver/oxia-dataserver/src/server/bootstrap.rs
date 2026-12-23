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
use grpc_compio::routing::RouteRequest;
use grpc_compio::server::{
    Router, ServerBridge, Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle,
};
use grpc_compio::transport;
use oxia_auth::oidc::http::HttpClient;
use oxia_auth::{AuthOptions, AuthenticationProvider, new_authentication_provider};
use oxia_db::kvstore::{self, StoreEnv};
use oxia_dscp::slots::{CtlSlot, Data, StandaloneShards};
use oxia_dsdp::ChecksumScheduler;
use oxia_dsdp::assignment::ShardAssignmentsDispatcher;
use oxia_dsdp::controller::shard_director::ShardDirector;
use oxia_dsdp::slots::{DataSlot, InstanceId};
use oxia_metrics as metric;
use oxia_rpc::grpc_server::{into_router, server};
use oxia_rt::Runtime;
use oxia_stream::method;
use oxia_tls::rustls::ServerConfig;
use oxia_wal::{self as wal, TrimmerOptions};
use roble::Fs;
use tokio::sync::mpsc::unbounded_channel;

use super::error::{SlotError, StartError};
use super::server::{Failure, Server};
use crate::manifest::Manifest;
use crate::option::{Options, PortOptions};
use crate::router::service::{CtlService, InternalService, PublicService};
use crate::router::{Placed, route_internal_call, route_public_call};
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
            let internal = Port::new("internal", &options.server.internal).await?;
            (Some(manifest), Some(internal))
        };
        let public = Port::new("public", &options.server.public).await?;
        let metric_options = options.observability.metric.clone();
        let validate_authority = options.feature_flags.is_authority_validation_enabled();
        let data_slots = options.server.cores().get();

        let (failed, failures) = unbounded_channel();
        let mail = SlotBridge::<CtlSlot<F, R>, Data<F, R>>::new();
        // The calls of the coordinator for the whole server come to the
        // internal port, and cross to the ctl slot, whose server has no
        // address
        let calls = ServerBridge::new().label("data-to-ctl");

        let panicked = failed.clone();
        let link = standalone.map(|_| calls.clone());
        let mut data = Slots::new("data", data_slots)
            .mailbox(move |slot_ctx: SlotContext| {
                let (name, panicked) = (format!("data-{}", slot_ctx.id()), panicked.clone());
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
                build_public_server(slot, public.clone(), validate_authority, link.clone())
            });
        if let Some(internal) = internal {
            let calls = calls.clone();
            data = data.add_server(move |slot| {
                build_internal_server(slot, internal.clone(), calls.clone())
            });
        }
        let data = data.serve();
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| CtlSlot::<F, R>::new(data_slots, manifest))
            .bridge(&mail)
            .add_server(move |slot_ctx: SlotContext<CtlSlot<F, R>>| async move {
                if let Some(shards) = standalone {
                    let led = CtlSlot::init_standalone(&slot_ctx, shards).await;
                    if let Err(error) = led {
                        let message = error.to_string();
                        let _ = failed.send(Failure::Standalone(error));
                        return Err(BoxError::from(message));
                    }
                }
                let server = server(&Runtime::compio(), None, None).bridge(&calls);
                Ok(into_router(server, Rc::new(CtlService::new(slot_ctx))))
            })
            .serve();

        let ready = wait_ready(&data, &ctl).await;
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
                Ok(Failure::Standalone(error)) => error.into(),
                Ok(Failure::Panicked(error)) => error.into(),
                Err(_) => SlotError::from(error).into(),
            });
        }
        if metric_options.is_enabled() {
            let started = async {
                let tls = metric_options.tls.try_into_server_tls_conf()?;
                Ok(metric::serve(&metric_options.bind_address, tls).await?)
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
            address: oxia_http::resolve(name, &options.bind_address).await?,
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
        Ok(server(runtime, self.tls, provider).listen(self.address))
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

/// The server of the public port on a data slot. In a standalone server, it waits
/// for the assignments, which come once the shards lead, and has the `link` of
/// the ctl slot, which no call crosses.
async fn build_public_server<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: SlotContext<Data<F, R>>,
    port: Port,
    validate_authority: bool,
    link: Option<ServerBridge>,
) -> Result<Router, BoxError> {
    let mut server = port
        .build_server(slot_ctx.local().director().runtime())
        .await?;
    if let Some(link) = &link {
        let assignments = slot_ctx.local().assignments();
        while !assignments.initialized() {
            assignments.changed().await;
        }
        server = server.bridge(link);
    }
    let routed = slot_ctx.clone();
    let server = server.route_by(
        Placed::new(slot_ctx.clone(), method::Port::Public),
        move |request: &RouteRequest<'_>| {
            route_public_call(routed.local(), validate_authority, request)
        },
    );
    let service = PublicService::new(slot_ctx, validate_authority);
    Ok(into_router(server, Rc::new(service)))
}

/// The server of the internal port on a data slot, whose calls for the whole server
/// cross `link`.
async fn build_internal_server<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: SlotContext<Data<F, R>>,
    port: Port,
    link: ServerBridge,
) -> Result<Router, BoxError> {
    let routed = slot_ctx.clone();
    let server = port
        .build_server(slot_ctx.local().director().runtime())
        .await?;
    let server = server
        .route_by(
            Placed::new(slot_ctx.clone(), method::Port::Internal),
            move |request: &RouteRequest<'_>| route_internal_call(routed.local(), request),
        )
        .bridge(&link);
    Ok(into_router(server, Rc::new(InternalService::new(slot_ctx))))
}

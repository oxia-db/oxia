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

use grpc_compio::BoxError;
use grpc_compio::server::{Router, Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle};
use grpc_compio::transport;
use oxia_auth::oidc::http::HttpClient;
use oxia_auth::{AuthOptions, AuthenticationProvider, new_authentication_provider};
use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_dsapi::server::{build_server, resolve};
use oxia_dscp::health::HealthService;
use oxia_dscp::slots::{CtlSlot, Data};
use oxia_dsdp::ChecksumScheduler;
use oxia_dsdp::slots::{DataSlot, InstanceId};
use oxia_metrics::grpc::register;
use oxia_proto::services::health::health_server::{self, HealthServer};
use oxia_proto::services::replication::oxia_coordination_server::{self, OxiaCoordinationServer};
use oxia_proto::services::replication::oxia_log_replication_server::{
    self, OxiaLogReplicationServer,
};
use oxia_rpc::grpc::MAX_GRPC_FRAME_SIZE;
use oxia_rt::Runtime;
use oxia_tls::rustls::ServerConfig;
use roble::Fs;
use tokio::sync::mpsc::unbounded_channel;

use super::error::{SlotError, StartError};
use super::server::Server;
use crate::manifest::Manifest;
use crate::option::{Options, PortOptions};
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::server::new_director;
use crate::service::{
    AuthorityCheck, CoordinationService, InstanceCheck, Placed, ReplicationService, route_call,
};

impl<F: Fs + Clone + Send + Sync + 'static, R: ReplicationRpc + 'static> Server<F, R> {
    pub(super) async fn bootstrap(
        mut options: Options,
        fs: F,
        new_rpc: impl Fn(&Runtime, Box<dyn Fn() -> String>) -> Rc<R> + Send + Sync + 'static,
    ) -> Result<Self, StartError> {
        options.fill_defaults();
        options.validate()?;
        // Go configures and binds the internal port first
        let manifest = Manifest::open(fs.clone(), &options.storage.database.dir).await?;
        let internal = Port::new("internal gRPC", &options.server.internal).await?;
        let public = Port::new("public gRPC", &options.server.public).await?;
        let validate_authority = options.feature_flags.is_authority_validation_enabled();
        let data_slots = options.server.cores().get();

        let (panicked, panics) = unbounded_channel();
        let bridge = SlotBridge::<CtlSlot<F, R>, Data<F, R>>::new();
        let data = Slots::new("data", data_slots)
            .mailbox(move |slot_ctx: SlotContext| {
                let (slot, panicked) = (format!("data-{}", slot_ctx.id()), panicked.clone());
                let runtime = Runtime::compio_reporting(move |message| {
                    let _ = panicked.send(SlotError::Panicked { slot, message });
                });
                build_data_slot(&runtime, &options, &fs, &new_rpc)
            })
            .bridge(&bridge)
            // They close in this order, as Go's
            .add_server(move |slot_ctx| {
                build_public_server(slot_ctx, public.clone(), validate_authority)
            })
            .add_server(move |slot_ctx| build_internal_server(slot_ctx, internal.clone()))
            .serve();
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| CtlSlot::<F, R>::new(data_slots, Some(manifest)))
            .bridge(&bridge)
            .serve();

        let ready = wait_ready(&data, &ctl).await;
        let ports = data.local_addrs();
        let port = |server: usize| ports.get(server).map_or(0, SocketAddr::port);
        let mut server = Server {
            public_port: port(0),
            internal_port: port(1),
            data: Some(data),
            ctl: Some(ctl),
            panics,
            stopped: None,
        };
        if let Err(error) = ready {
            server.stop().await;
            return Err(SlotError::from(error).into());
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
    runtime: &Runtime,
    options: &Options,
    fs: &F,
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
    let director = new_director(runtime, fs, &options.storage, slots, &rpc, &assignments);
    let interval = options.scheduler.checksum.interval.to_duration();
    if !interval.is_zero() {
        let scheduler = ChecksumScheduler::new(runtime.clone(), interval, &director);
        runtime.spawn(scheduler.run()).detach();
    }
    DataSlot::new(director, assignments, instance_id)
}

/// The server of the public port on a data slot.
async fn build_public_server<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: SlotContext<Data<F, R>>,
    port: Port,
    validate: bool,
) -> Result<Router, BoxError> {
    let server = port
        .build_server(slot_ctx.local().director().runtime())
        .await?;
    let assignments = Rc::clone(slot_ctx.local().assignments());
    let check = AuthorityCheck {
        assignments: Rc::clone(&assignments),
        validate,
    };
    register(health_server::SERVICE_NAME);
    Ok(server
        .route_by(Placed(slot_ctx), route_call)
        .layer(check)
        .add_service(HealthServer::new(HealthService::new(assignments))))
}

/// The server of the internal port on a data slot.
async fn build_internal_server<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: SlotContext<Data<F, R>>,
    port: Port,
) -> Result<Router, BoxError> {
    let server = port
        .build_server(slot_ctx.local().director().runtime())
        .await?;
    let coordination = OxiaCoordinationServer::new(CoordinationService::new(slot_ctx.clone()))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    let replication = OxiaLogReplicationServer::new(ReplicationService::new(slot_ctx.clone()))
        .max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
    let health = HealthService::new(Rc::clone(slot_ctx.local().assignments()));
    register(oxia_coordination_server::SERVICE_NAME);
    register(oxia_log_replication_server::SERVICE_NAME);
    register(health_server::SERVICE_NAME);
    Ok(server
        .route_by(Placed(slot_ctx.clone()), route_call)
        .layer(InstanceCheck { slot_ctx })
        .add_service(coordination)
        .add_service(replication)
        .add_service(HealthServer::new(health)))
}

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

//! The slot of the coordinator, the only thread that it has, with the gRPC servers of its two ports,
//! grpc-compio's, with the settings of Oxia's. Each is built in one place, whole, though the two have the
//! same settings, as those of the data server.

use std::convert::Infallible;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use grpc_compio::BoxError;
use grpc_compio::server::{HandlerPanics, Mailbox, Server, Slot, SlotContext, SlotHandle};
use grpc_compio::transport::ServerTlsConfig;
use oxia_async::{CancellationToken, Tasks};
use oxia_auth::oidc::http::HttpClient;
use oxia_auth::{GrpcAuthenticationDelegator, new_authentication_provider};
use oxia_coord_config::{Config, ConfigFile, MetadataConfig, watch_config};
use oxia_coord_ctl::rpc::CoordinationProvider;
use oxia_coord_metadata::error::MetadataError;
use oxia_coord_metadata::{Metadata, MetadataProvider};
use oxia_metrics::grpc::{GoMetrics, register_metrics};
use oxia_proto::services::admin::oxia_admin_server::{self, OxiaAdminServer};
use oxia_proto::services::health::health_server::{self, HealthServer};
use oxia_rpc::grpc::{
    HANDSHAKE_TIMEOUT, KEEP_ALIVE_MIN_TIME, KEEP_ALIVE_PERMIT_WITHOUT_STREAM, MAX_GRPC_FRAME_SIZE,
    MAX_HEADER_LIST_SIZE, SHUTDOWN_GRACE, TCP_KEEPALIVE_IDLE, TCP_KEEPALIVE_INTERVAL,
    TCP_KEEPALIVE_RETRIES, WINDOW_SIZE,
};
use oxia_rpc::server::GrpcServer;

use crate::handler::{AdminService, HealthService};
use crate::leadership::Leadership;

#[cfg(test)]
#[path = "test/slot.rs"]
mod tests;

/// Makes the provider of the metadata, on the slot.
pub type NewMetadataProvider<P> =
    dyn Fn(CancellationToken, &MetadataConfig) -> Result<P, MetadataError> + Send + Sync;

/// The slot that the whole coordinator runs on: it leads whenever it can, follows the file of the
/// configuration, and serves the ports, whether it leads or not.
pub struct CoordinatorSlot<P: MetadataProvider, C: CoordinationProvider> {
    /// In a child of the context of the coordinator. Once that context ends, the health says so, and the
    /// leadership ends.
    tasks: Rc<Tasks>,
    leadership: Rc<Leadership<P, C>>,
}

impl<P: MetadataProvider, C: CoordinationProvider> CoordinatorSlot<P, C> {
    /// The slot of a coordinator in the context `coordinator_ctx`, which starts to lead, or to wait for it, and
    /// follows the `file` of `config`, if it comes from one.
    ///
    /// # Errors
    ///
    /// The provider of the metadata can't be made.
    fn try_new(
        coordinator_ctx: &CancellationToken,
        config: Config,
        file: Option<ConfigFile>,
        new_metadata_provider: &NewMetadataProvider<P>,
        new_coordination_provider: impl Fn(String) -> C + 'static,
    ) -> Result<Self, MetadataError> {
        let tasks = Rc::new(Tasks::new(coordinator_ctx.child_token()));
        let ctx = tasks.ctx();
        let provider = new_metadata_provider(ctx.child_token(), &config.metadata)?;
        // As the Lease of Kubernetes has it
        let name = config.metadata.name.trim();
        let metadata = Metadata::new(ctx.child_token(), provider, name);
        let leadership = Leadership::new(name, metadata, new_coordination_provider);
        let leadership = Rc::new(leadership);
        tasks.spawn(Rc::clone(&leadership).lead(ctx.clone()));
        if let Some(file) = file {
            tasks.spawn(watch_config(ctx.clone(), file, config));
        }
        Ok(CoordinatorSlot { tasks, leadership })
    }

    /// Starts the thread of a coordinator in the context `ctx`, with the servers of its `public` port and of
    /// its `internal` one. Its handle comes at once: it is ready once it says so, which it doesn't need the
    /// leadership for.
    pub fn bootstrap(
        ctx: CancellationToken,
        config: Config,
        file: Option<ConfigFile>,
        new_metadata_provider: Arc<NewMetadataProvider<P>>,
        new_coordination_provider: impl Fn(String) -> C + Send + 'static,
        public: GrpcServer,
        internal: GrpcServer,
    ) -> SlotHandle<Self> {
        Slot::new("coordinator")
            .mailbox(move |_: SlotContext| {
                let new_metadata_provider = &*new_metadata_provider;
                CoordinatorSlot::try_new(
                    &ctx,
                    config,
                    file,
                    new_metadata_provider,
                    new_coordination_provider,
                )
            })
            .add_server(move |slot_ctx: SlotContext<Self>| async move {
                // Of the services, at zero before the first call, as Go's
                register_metrics(oxia_admin_server::SERVICE_NAME);
                register_metrics(health_server::SERVICE_NAME);
                let slot = slot_ctx.local();
                let mut server = Server::builder()
                    .initial_stream_window_size(WINDOW_SIZE)
                    .initial_connection_window_size(WINDOW_SIZE)
                    .handshake_timeout(HANDSHAKE_TIMEOUT)
                    // The pings that Go's EnforcementPolicy allows
                    .http2_keepalive_min_interval(KEEP_ALIVE_MIN_TIME)
                    .http2_keepalive_permit_while_idle(KEEP_ALIVE_PERMIT_WITHOUT_STREAM)
                    // A client may cancel any number of calls before they are taken up, as with grpc-go. Past
                    // h2's default, 20, the port would close the connection under the client's other calls. That
                    // guards a limit on the calls open at once, and the ports have none
                    .http2_max_pending_accept_reset_streams(usize::MAX)
                    .http2_max_header_list_size(MAX_HEADER_LIST_SIZE)
                    .http2_soft_max_header_list_size(MAX_HEADER_LIST_SIZE)
                    // A panic stops the slot, as on the ports of the data server
                    .handler_panics(HandlerPanics::Propagate)
                    .tcp_keepalive(TCP_KEEPALIVE_IDLE)
                    .tcp_keepalive_interval(TCP_KEEPALIVE_INTERVAL)
                    .tcp_keepalive_retries(TCP_KEEPALIVE_RETRIES)
                    .observer(GoMetrics::Server)
                    .listen(public.address)
                    .shutdown_grace(SHUTDOWN_GRACE);
                if public.authentication.is_enabled() {
                    // The token of each call is checked before the call is read, as Go's interceptors do
                    // before its handler
                    let options = &public.authentication;
                    let made =
                        new_authentication_provider(&slot.tasks, &HttpClient::system(), options)
                            .await;
                    let provider = made.inspect_err(|error| {
                        tracing::error!(?options, %error, "Failed to init authentication provider");
                    })?;
                    server = server.authenticate(GrpcAuthenticationDelegator::new(provider));
                }
                if let Some(tls) = public.tls {
                    let tls =
                        ServerTlsConfig::from_rustls(tls).handshake_timeout(HANDSHAKE_TIMEOUT);
                    server = server
                        .tls_config(tls)
                        .expect("a rustls configuration of its own is a valid one");
                }
                let admin = AdminService::new(Rc::clone(&slot.leadership));
                let health = HealthService::new(slot.tasks.ctx().clone());
                Ok::<_, BoxError>(
                    server
                        .add_service(
                            OxiaAdminServer::new(admin)
                                .max_decoding_message_size(MAX_GRPC_FRAME_SIZE),
                        )
                        .add_service(HealthServer::new(health)),
                )
            })
            .add_server(move |slot_ctx: SlotContext<Self>| async move {
                let slot = slot_ctx.local();
                // The settings of the public port
                let mut server = Server::builder()
                    .initial_stream_window_size(WINDOW_SIZE)
                    .initial_connection_window_size(WINDOW_SIZE)
                    .handshake_timeout(HANDSHAKE_TIMEOUT)
                    .http2_keepalive_min_interval(KEEP_ALIVE_MIN_TIME)
                    .http2_keepalive_permit_while_idle(KEEP_ALIVE_PERMIT_WITHOUT_STREAM)
                    .http2_max_pending_accept_reset_streams(usize::MAX)
                    .http2_max_header_list_size(MAX_HEADER_LIST_SIZE)
                    .http2_soft_max_header_list_size(MAX_HEADER_LIST_SIZE)
                    .handler_panics(HandlerPanics::Propagate)
                    .tcp_keepalive(TCP_KEEPALIVE_IDLE)
                    .tcp_keepalive_interval(TCP_KEEPALIVE_INTERVAL)
                    .tcp_keepalive_retries(TCP_KEEPALIVE_RETRIES)
                    .observer(GoMetrics::Server)
                    .listen(internal.address)
                    .shutdown_grace(SHUTDOWN_GRACE);
                if internal.authentication.is_enabled() {
                    let options = &internal.authentication;
                    let made =
                        new_authentication_provider(&slot.tasks, &HttpClient::system(), options)
                            .await;
                    let provider = made.inspect_err(|error| {
                        tracing::error!(?options, %error, "Failed to init authentication provider");
                    })?;
                    server = server.authenticate(GrpcAuthenticationDelegator::new(provider));
                }
                if let Some(tls) = internal.tls {
                    let tls =
                        ServerTlsConfig::from_rustls(tls).handshake_timeout(HANDSHAKE_TIMEOUT);
                    server = server
                        .tls_config(tls)
                        .expect("a rustls configuration of its own is a valid one");
                }
                let health = HealthService::new(slot.tasks.ctx().clone());
                Ok::<_, BoxError>(server.add_service(HealthServer::new(health)))
            })
            .serve()
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> Mailbox for CoordinatorSlot<P, C> {
    /// Nobody tells it anything: the calls reach the slot by its ports, and nothing else does.
    type Message = Infallible;

    async fn on_message(&self, _: &SlotContext<Self>, message: Infallible) {
        match message {}
    }

    /// Ends the leadership, and the watches of the health, which the ports would wait for.
    async fn on_shutdown(&self, _: &SlotContext<Self>) {
        self.tasks.ctx().cancel();
    }

    /// Waits until the leadership has ended, with its cluster, and is given up.
    async fn stop(&self, _: &SlotContext<Self>) {
        self.tasks.close().await;
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> fmt::Debug for CoordinatorSlot<P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoordinatorSlot").finish_non_exhaustive()
    }
}

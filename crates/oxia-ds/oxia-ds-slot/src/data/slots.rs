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

//! The start of the data slots, with the gRPC servers of the ports, grpc-compio's, with the settings of
//! Oxia's. Each is built in one place, whole, though the two have the same settings.
//!
//! The Go server leaves gRPC to grpc-go 1.85, and grpc-compio does what
//! grpc-go does where a client can tell: it checks the head of a request in
//! grpc-go's order, refuses it with the same HTTP status and code (D46), and
//! answers with the same headers. A read or a send of a message that fails
//! ends the call at once with its status, whatever the service returns after,
//! and a deadline that passes resets the call with `CANCEL`.

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use compio_tls::rustls::ServerConfig;
use futures_util::stream;
use grpc_compio::BoxError;
use grpc_compio::server::{
    Accepted, HandlerPanics, Listener, Routes, Server, ServerBridge, SlotContext, Slots,
    SlotsHandle,
};
use grpc_compio::transport::ServerTlsConfig;
use oxia_async::CancellationToken;
use oxia_auth::oidc::http::HttpClient;
use oxia_auth::{AuthOptions, GrpcAuthenticationDelegator, new_authentication_provider};
use oxia_ds_config::GrpcPortConfig;
use oxia_ds_shard::Director;
use oxia_ds_shard::transport::ReplicationProvider;
use oxia_metrics::grpc::{GoMetrics, register_metrics};
use oxia_net::resolve_bind_address;
use oxia_proto::services::compat::oxia_client_server as compat;
use oxia_proto::services::replication::oxia_coordination_server::{self, OxiaCoordinationServer};
use oxia_proto::services::replication::oxia_log_replication_server::{
    self, OxiaLogReplicationServer,
};
use oxia_proto::services::v1::oxia_client_server as v1;
use oxia_rpc::grpc::{
    MAX_GRPC_FRAME_SIZE, MAX_HEADER_LIST_SIZE, TCP_KEEPALIVE_IDLE, TCP_KEEPALIVE_INTERVAL,
    TCP_KEEPALIVE_RETRIES,
};
use roble::Fs;

use super::handler::{ClientService, CoordinationService, ReplicationService};
use super::{DataSlot, DataSlotConfig, SharedState};
use crate::Bridge;
use crate::admission::{AuthorityControl, InstanceControl};
use crate::error::SlotError;
use crate::initial::NoteAuthority;
use crate::route::{ShardPlacement, find_internal_route, find_route};

#[cfg(test)]
#[path = "../test/data/slots.rs"]
mod tests;

/// The window that a stream of HTTP/2 starts with, as grpc-go's. It grows as grpc-go's too, up to
/// 16 MiB, with what the link takes in a round trip: a client sends no more than that before it waits.
const STREAM_WINDOW_SIZE: u32 = 65_535;

/// The window of a connection of HTTP/2. A call that waits keeps its part of it, where grpc-go gives it
/// back as the bytes come. So it has room for many of them: one doesn't hold back the others.
const CONNECTION_WINDOW_SIZE: u32 = 16 << 20;

/// How long a client has for the TLS handshake of a new connection, and then to
/// start HTTP/2 on it, before the server closes it: grpc-go's
/// `connectionTimeout`, which covers both.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);

/// The most often that a client may ping the server: Go's
/// `defaultGrpcServerKeepAliveMinTime`. Oxia's clients ping every 10 s; a
/// client that pings more often is sent GOAWAY `too_many_pings`.
const KEEP_ALIVE_MIN_TIME: Duration = Duration::from_secs(5);

/// Whether a client may ping with no call open: Go's
/// `defaultGrpcServerKeepPermitWithoutStream`. Oxia's clients ping while idle.
const KEEP_ALIVE_PERMIT_WITHOUT_STREAM: bool = true;

/// How many calls a client may cancel before the server takes them up: any number, as with grpc-go. Past
/// `h2`'s default, 20, the server would close the connection under the client's other calls, e.g. when the
/// deadlines of many calls pass while the slot is busy. That guards a limit on the calls open at once, and
/// the server has none.
const MAX_PENDING_ACCEPT_RESET_STREAMS: usize = usize::MAX;

/// How long the calls that are left on a port that stops may take to end. Every shard is closed by
/// then, and has ended its calls: what still runs only waits for its client, who may never take
/// what is left. The port then cuts the call, where Go's `GracefulStop` waits for ever. A client
/// that is only slow has the time to take what was sent to it, with the status of its call.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// The gRPC server of a port, as its [`GrpcPortConfig`] says: its address, looked up and found free,
/// its TLS, loaded, and how it checks the tokens. Each data slot makes a server of its own from it.
#[derive(Clone)]
pub struct GrpcServer {
    address: SocketAddr,
    tls: Option<Arc<ServerConfig>>,
    authentication: AuthOptions,
}

impl fmt::Debug for GrpcServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpcServer")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl GrpcServer {
    /// The server of the port `name` of `config`, whose address no other server has.
    pub async fn new(name: &str, config: &GrpcPortConfig) -> Result<Self, SlotError> {
        let tls = config.tls.try_into_server_tls_conf()?;
        let bind_address = &config.bind_address;
        let address = resolve_bind_address(bind_address).await;
        Ok(GrpcServer {
            address: address.map_err(SlotError::bind(name, bind_address))?,
            tls,
            authentication: config.auth.clone(),
        })
    }
}

/// The data slots of a server, before they start.
pub struct DataSlots<'a, F, R>
where
    F: Fs + Clone + 'static,
    R: ReplicationProvider + 'static,
{
    ctx: CancellationToken,
    config: DataSlotConfig<F, R>,
    shared: SharedState,
    bridge: &'a Bridge<Director<F, R>>,
    public: (GrpcServer, ServerBridge),
    /// None if the server has initial shards.
    internal: Option<(GrpcServer, ServerBridge)>,
}

impl<F, R> fmt::Debug for DataSlots<'_, F, R>
where
    F: Fs + Clone + 'static,
    R: ReplicationProvider + 'static,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataSlots")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<'a, F, R> DataSlots<'a, F, R>
where
    F: Fs + Clone + Send + Sync + 'static,
    R: ReplicationProvider + 'static,
{
    /// The data slots of a server in the context `ctx`, each of which starts from `config`, has what is
    /// `shared`, is joined to the ctl slot by `bridge`, and serves the `public` port and the `internal`
    /// one, with the [`ServerBridge`] of each, which takes the calls for the whole server and the health
    /// checks to the ctl slot. Without an internal port, the server has initial shards: the public one
    /// serves once they lead.
    pub fn new(
        ctx: CancellationToken,
        config: DataSlotConfig<F, R>,
        shared: SharedState,
        bridge: &'a Bridge<Director<F, R>>,
        public: (GrpcServer, ServerBridge),
        internal: Option<(GrpcServer, ServerBridge)>,
    ) -> Self {
        DataSlots {
            ctx,
            config,
            shared,
            bridge,
            public,
            internal,
        }
    }

    /// Starts the threads, and all that they serve. Their handle comes at once: they are ready once
    /// it says so, which they may need the ctl slot for.
    ///
    /// The token is cancelled as soon as one of them stops, once they are ready. The handle ends only once
    /// all of them have ended, seconds after one that fails.
    pub fn bootstrap(self) -> (SlotsHandle<DataSlot<Director<F, R>>>, CancellationToken) {
        let DataSlots {
            ctx,
            config,
            shared,
            bridge,
            public,
            internal,
        } = self;
        let has_initial_shards = internal.is_none();
        let stopping = CancellationToken::new();
        let stops = stopping.clone();
        let validate_authority = config.validate_authority;
        let mut slots = Slots::new("data", config.data_slots.get())
            .mailbox(move |slot_ctx: SlotContext| {
                let leaders = shared.leaders[slot_ctx.id().index()].clone();
                DataSlot::new(ctx.clone(), &config, &shared, leaders)
            })
            .bridge(bridge)
            // A server without a port, ahead of the others: grpc-compio gives a slot as long to close its
            // shards as the calls of its first server get to end: for ever for this one, and not the 5 s of
            // the ports. No connection ever comes to it. It is the first to stop too, without any call to
            // wait for, and drops its listener then: so it tells of a slot that fails.
            // TODO: remove it once grpc-compio has a time limit for the close of a slot apart from that of
            // its servers, and its handle says that a slot failed before all have ended.
            .add_server(move |_| {
                let stops = stops.clone().drop_guard();
                let no_connection = stream::poll_fn(move |_| {
                    let _dropped_with_the_listener = &stops;
                    Poll::<Option<io::Result<Accepted>>>::Pending
                });
                Server::builder()
                    .listener(Listener::from_incoming(no_connection))
                    .add_routes(Routes::default())
            })
            // They close in this order, as Go's
            .add_server(move |slot_ctx: SlotContext<DataSlot<Director<F, R>>>| {
                let (port, calls) = public.clone();
                async move {
                    let assignments = Rc::clone(&slot_ctx.local().assignments);
                    // They come once the initial shards lead: the clients find the server ready
                    while has_initial_shards && !assignments.initialized() {
                        assignments.changed().await;
                    }
                    // Of the services, at zero before the first call, as Go's
                    register_metrics(v1::SERVICE_NAME);
                    register_metrics(compat::SERVICE_NAME);
                    let mut server = Server::builder()
                        .initial_stream_window_size(STREAM_WINDOW_SIZE)
                        .initial_connection_window_size(CONNECTION_WINDOW_SIZE)
                        .http2_adaptive_window(true)
                        .handshake_timeout(HANDSHAKE_TIMEOUT)
                        // The pings that Go's EnforcementPolicy allows
                        .http2_keepalive_min_interval(KEEP_ALIVE_MIN_TIME)
                        .http2_keepalive_permit_while_idle(KEEP_ALIVE_PERMIT_WITHOUT_STREAM)
                        .http2_max_pending_accept_reset_streams(MAX_PENDING_ACCEPT_RESET_STREAMS)
                        .http2_max_header_list_size(MAX_HEADER_LIST_SIZE)
                        .http2_soft_max_header_list_size(MAX_HEADER_LIST_SIZE)
                        // A panic stops the slot, as that of any of its tasks does: the shards of the
                        // call may be half-updated
                        .handler_panics(HandlerPanics::Propagate)
                        .tcp_keepalive(TCP_KEEPALIVE_IDLE)
                        .tcp_keepalive_interval(TCP_KEEPALIVE_INTERVAL)
                        .tcp_keepalive_retries(TCP_KEEPALIVE_RETRIES)
                        .observer(GoMetrics::Server)
                        .listen(port.address)
                        .shutdown_grace(SHUTDOWN_GRACE);
                    if port.authentication.is_enabled() {
                        // The token of each call is checked before the call is routed or read, as Go's
                        // interceptors do before its handler
                        let (tasks, client) = (&slot_ctx.local().tasks, HttpClient::system());
                        let options = &port.authentication;
                        let made = new_authentication_provider(tasks, &client, options).await;
                        let provider = made.inspect_err(|error| {
                            tracing::error!(?options, %error, "Failed to init authentication provider");
                        })?;
                        let delegator = GrpcAuthenticationDelegator::new(provider);
                        server = server.authenticate(delegator);
                    }
                    if let Some(tls) = port.tls {
                        let tls = ServerTlsConfig::from_rustls(tls).handshake_timeout(HANDSHAKE_TIMEOUT);
                        server = server
                            .tls_config(tls)
                            .expect("a rustls configuration of its own is a valid one");
                    }
                    let mut router = server
                        .route_by(ShardPlacement::new(slot_ctx.clone()), find_route)
                        .bridge(&calls)
                        .interceptor(AuthorityControl {
                            assignments,
                            validate: validate_authority,
                        })
                        .add_service(
                            v1::OxiaClientServer::new(ClientService::new(&slot_ctx))
                                .max_decoding_message_size(MAX_GRPC_FRAME_SIZE),
                        )
                        // For the clients that know the service by its former name
                        .add_service(
                            compat::OxiaClientServer::new(ClientService::new(&slot_ctx))
                                .max_decoding_message_size(MAX_GRPC_FRAME_SIZE),
                        );
                    if has_initial_shards {
                        router = router.interceptor(NoteAuthority);
                    }
                    Ok::<_, BoxError>(router)
                }
            });
        if let Some((internal, calls)) = internal {
            slots = slots.add_server(move |slot_ctx: SlotContext<DataSlot<Director<F, R>>>| {
                let (port, calls) = (internal.clone(), calls.clone());
                async move {
                    register_metrics(oxia_coordination_server::SERVICE_NAME);
                    register_metrics(oxia_log_replication_server::SERVICE_NAME);
                    // The settings of the public port
                    let mut server = Server::builder()
                        .initial_stream_window_size(STREAM_WINDOW_SIZE)
                        .initial_connection_window_size(CONNECTION_WINDOW_SIZE)
                        .http2_adaptive_window(true)
                        .handshake_timeout(HANDSHAKE_TIMEOUT)
                        .http2_keepalive_min_interval(KEEP_ALIVE_MIN_TIME)
                        .http2_keepalive_permit_while_idle(KEEP_ALIVE_PERMIT_WITHOUT_STREAM)
                        .http2_max_pending_accept_reset_streams(MAX_PENDING_ACCEPT_RESET_STREAMS)
                        .http2_max_header_list_size(MAX_HEADER_LIST_SIZE)
                        .http2_soft_max_header_list_size(MAX_HEADER_LIST_SIZE)
                        .handler_panics(HandlerPanics::Propagate)
                        .tcp_keepalive(TCP_KEEPALIVE_IDLE)
                        .tcp_keepalive_interval(TCP_KEEPALIVE_INTERVAL)
                        .tcp_keepalive_retries(TCP_KEEPALIVE_RETRIES)
                        .observer(GoMetrics::Server)
                        .listen(port.address)
                        .shutdown_grace(SHUTDOWN_GRACE);
                    if port.authentication.is_enabled() {
                        let (tasks, client) = (&slot_ctx.local().tasks, HttpClient::system());
                        let options = &port.authentication;
                        let made = new_authentication_provider(tasks, &client, options).await;
                        let provider = made.inspect_err(|error| {
                            tracing::error!(?options, %error, "Failed to init authentication provider");
                        })?;
                        let delegator = GrpcAuthenticationDelegator::new(provider);
                        server = server.authenticate(delegator);
                    }
                    if let Some(tls) = port.tls {
                        let tls = ServerTlsConfig::from_rustls(tls).handshake_timeout(HANDSHAKE_TIMEOUT);
                        server = server
                            .tls_config(tls)
                            .expect("a rustls configuration of its own is a valid one");
                    }
                    Ok::<_, BoxError>(
                        server
                            .route_by(ShardPlacement::new(slot_ctx.clone()), find_internal_route)
                            .bridge(&calls)
                            .interceptor(InstanceControl(slot_ctx.clone()))
                            // A change of a shard has more than one step: it goes on to its end once its caller, the
                            // coordinator or a leader, is gone
                            .add_service(
                                OxiaCoordinationServer::new(CoordinationService::new(
                                    slot_ctx.clone(),
                                ))
                                .max_decoding_message_size(MAX_GRPC_FRAME_SIZE)
                                .shielded(),
                            )
                            .add_service(
                                OxiaLogReplicationServer::new(ReplicationService::new(&slot_ctx))
                                    .max_decoding_message_size(MAX_GRPC_FRAME_SIZE)
                                    .shielded(),
                            ),
                    )
                }
            });
        }
        (slots.serve(), stopping)
    }
}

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

//! The gRPC server of a port, grpc-compio's, with the settings of Oxia's.
//!
//! The Go server leaves gRPC to grpc-go 1.85, and grpc-compio does what
//! grpc-go does where a client can tell: it checks the head of a request in
//! grpc-go's order, refuses it with the same HTTP status and code (D46), and
//! answers with the same headers. A read or a send of a message that fails
//! ends the call at once with its status, whatever the service returns after,
//! and a deadline that passes resets the call with `CANCEL`.

use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use compio_tls::rustls::ServerConfig;
use grpc_compio::BoxError;
use grpc_compio::server::{HandlerPanics, Server};
use grpc_compio::service::InterceptorLayer;
use grpc_compio::transport::ServerTlsConfig;
use oxia_async::Tasks;
use oxia_auth::oidc::http::HttpClient;
use oxia_auth::{AuthOptions, GrpcAuthenticationDelegator, new_authentication_provider};
use oxia_config::GrpcPortConfig;
use oxia_metrics::grpc::GoMetrics;
use oxia_net::resolve_bind_address;
use oxia_rpc::grpc::{
    MAX_HEADER_LIST_SIZE, TCP_KEEPALIVE_IDLE, TCP_KEEPALIVE_INTERVAL, TCP_KEEPALIVE_RETRIES,
};

use crate::error::SlotError;

#[cfg(test)]
#[path = "../../test/data/port/server.rs"]
mod tests;

/// How long a client has to start HTTP/2 on a new connection, before the
/// server closes it: grpc-go's `connectionTimeout`.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);

/// The most often that a client may ping the server: Go's
/// `defaultGrpcServerKeepAliveMinTime`. Oxia's clients ping every 10 s; a
/// client that pings more often is sent GOAWAY `too_many_pings`.
const KEEP_ALIVE_MIN_TIME: Duration = Duration::from_secs(5);

/// Whether a client may ping with no call open: Go's
/// `defaultGrpcServerKeepPermitWithoutStream`. Oxia's clients ping while idle.
const KEEP_ALIVE_PERMIT_WITHOUT_STREAM: bool = true;

/// How long the calls that are left on a port that stops may take to end. Every shard is closed by
/// then, and has ended its calls: what still runs only waits for its client, who may never take
/// what is left. The port then cuts the call, where Go's `GracefulStop` waits for ever. A client
/// that is only slow has the time to take what was sent to it, with the status of its call.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// The gRPC server of a port, as its [`GrpcPortConfig`] says: its address, looked up and found free,
/// and its TLS, loaded. Each data slot builds its own from it.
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

    /// The server on a data slot, with Go's settings, which has no service yet. What it fetches as it
    /// serves is among `tasks`, those of the slot.
    ///
    /// With TLS, a connection starts it before HTTP/2. With authentication, the token of each call is
    /// checked before the call is routed or read, as Go's interceptors do before its handler: a call
    /// that the provider refuses ends with `Unauthenticated`.
    pub(crate) async fn build(self, tasks: &Rc<Tasks>) -> Result<Server, BoxError> {
        let mut server = Server::builder()
            .initial_stream_window_size(65_535)
            .initial_connection_window_size(65_535)
            .handshake_timeout(HANDSHAKE_TIMEOUT)
            // The pings that Go's EnforcementPolicy allows
            .http2_keepalive_min_interval(KEEP_ALIVE_MIN_TIME)
            .http2_keepalive_permit_while_idle(KEEP_ALIVE_PERMIT_WITHOUT_STREAM)
            .http2_max_header_list_size(MAX_HEADER_LIST_SIZE)
            .http2_soft_max_header_list_size(MAX_HEADER_LIST_SIZE)
            // A panic stops the slot, as that of any of its tasks does: the
            // shards of the call may be half-updated
            .handler_panics(HandlerPanics::Propagate)
            .tcp_keepalive(TCP_KEEPALIVE_IDLE)
            .tcp_keepalive_interval(TCP_KEEPALIVE_INTERVAL)
            .tcp_keepalive_retries(TCP_KEEPALIVE_RETRIES)
            .observer(GoMetrics::Server)
            .listen(self.address)
            .shutdown_grace(SHUTDOWN_GRACE);
        if self.authentication.is_enabled() {
            let (client, options) = (HttpClient::system(), &self.authentication);
            let made = new_authentication_provider(tasks, &client, options).await;
            let provider = made.inspect_err(|error| {
                tracing::error!(?options, %error, "Failed to init authentication provider");
            })?;
            let delegator = GrpcAuthenticationDelegator::new(provider);
            server = server.authenticate(InterceptorLayer::new(delegator));
        }
        if let Some(tls) = self.tls {
            server = server
                .tls_config(ServerTlsConfig::from_rustls(tls))
                .expect("a rustls configuration of its own is a valid one");
        }
        Ok(server)
    }
}

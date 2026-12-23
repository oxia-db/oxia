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
//! grpc-compio's server with the settings of Oxia's ports.
//!
//! The Go server leaves gRPC to grpc-go 1.85, and grpc-compio does what
//! grpc-go does where a client can tell: it checks the head of a request in
//! grpc-go's order, refuses it with the same HTTP status and code (D46), and
//! answers with the same headers. A read or a send of a message that fails
//! ends the call at once with its status, whatever the service returns after,
//! and a deadline that passes resets the call with `CANCEL`.

use std::io;
use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use compio::net::ToSocketAddrsAsync;
use compio_tls::rustls::ServerConfig;
use grpc_compio::server::{
    Call, FromInterceptor, HandlerPanics, Listener, ListenerOptions, NamedService,
    RequestSettings, Service,
};
use grpc_compio::service::CallType;
use grpc_compio::transport::{Server, ServerTlsConfig};
use oxia_auth::{AuthenticationProvider, GrpcAuthenticationDelegator};
use oxia_error::Status;
use oxia_metrics::grpc::GoMetrics;
use oxia_rt::Runtime;

#[cfg(test)]
#[path = "test/server/mod.rs"]
mod tests;

/// The most bytes of the headers of a call, as grpc-go takes them: a token may
/// be long.
pub(crate) const MAX_HEADER_LIST_SIZE: u32 = 16 << 20;

/// The time without traffic before Go's sockets send the first TCP keep-alive
/// probe.
pub(crate) const KEEPALIVE_IDLE: Duration = Duration::from_secs(15);

/// The time between Go's TCP keep-alive probes.
pub(crate) const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);

/// The TCP keep-alive probes that go unanswered before Go's sockets fail the
/// connection.
pub(crate) const KEEPALIVE_RETRIES: u32 = 9;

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

/// A server with Go's settings, which has no service yet, and nothing to
/// listen on.
///
/// With `tls`, a connection starts TLS before HTTP/2. With `authentication`,
/// the token of each call is checked before the call is routed or read, as
/// Go's interceptors do before its handler: a call that the provider refuses
/// ends with `Unauthenticated`.
#[must_use]
pub fn build_server(
    runtime: &Runtime,
    tls: Option<Arc<ServerConfig>>,
    authentication: Option<Rc<dyn AuthenticationProvider>>,
) -> Server {
    let server = Server::builder()
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535)
        .handshake_timeout(HANDSHAKE_TIMEOUT)
        // The pings that Go's EnforcementPolicy allows
        .http2_keepalive_min_time(KEEP_ALIVE_MIN_TIME)
        .http2_keepalive_permit_without_stream(KEEP_ALIVE_PERMIT_WITHOUT_STREAM)
        .http2_max_header_list_size(MAX_HEADER_LIST_SIZE)
        .http2_soft_max_header_list_size(MAX_HEADER_LIST_SIZE)
        // A panic stops the slot, as that of any of its tasks does: the
        // shards of the call may be half-updated
        .handler_panics(HandlerPanics::Propagate)
        .tcp_keepalive(KEEPALIVE_IDLE)
        .tcp_keepalive_interval(KEEPALIVE_INTERVAL)
        .tcp_keepalive_retries(KEEPALIVE_RETRIES)
        .observer(GoMetrics::Server);
    let mut server = match authentication {
        Some(provider) => server.authenticate(FromInterceptor(GrpcAuthenticationDelegator::new(
            runtime.clone(),
            provider,
        ))),
        None => server,
    };
    if let Some(tls) = tls {
        let tls = ServerTlsConfig::from_rustls(tls);
        server = server
            .tls_config(tls)
            .expect("a rustls configuration of its own is a valid one");
    }
    server
}

/// What a port checks of a call before its service gets it, as Go's
/// interceptors do.
pub trait Guard: 'static {
    /// Refuses `call` with the status that it returns.
    fn check(&self, call: &mut Call) -> impl Future<Output = Result<(), Status>>;
}

/// A service whose calls a [`Guard`] checks first.
#[derive(Debug)]
pub struct Guarded<S, G> {
    service: S,
    guard: G,
}

impl<S, G> Guarded<S, G> {
    /// `service`, whose calls `guard` checks.
    pub fn new(service: S, guard: G) -> Self {
        Guarded { service, guard }
    }
}

impl<S: Service, G: Guard> Service for Guarded<S, G> {
    async fn call(&self, mut call: Call) -> grpc_compio::Status {
        match self.guard.check(&mut call).await {
            Ok(()) => self.service.call(call).await,
            Err(status) => status.into(),
        }
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        self.service.call_type(method)
    }

    fn request_settings(&self) -> RequestSettings {
        self.service.request_settings()
    }
}

impl<S: NamedService, G> NamedService for Guarded<S, G> {
    const NAME: &'static str = S::NAME;
}

/// The address that `bind_address` names, `host:port`, as Go's `net.Listen`
/// takes it: the host is an IP address, or a name, which binds its first IPv4
/// address, else its first one, or nothing, for every address; the port is a
/// number, or nothing, for one that the system picks.
///
/// # Errors
///
/// If it isn't an address, or if the port is taken: the sockets of the slots
/// share the port, and would let another server share it too.
pub async fn resolve(name: &str, bind_address: &str) -> Result<SocketAddr, BindError> {
    let resolved = async {
        let address = lookup(bind_address).await?;
        if address.port() != 0 {
            // Its options are Go's: another server that has just closed on
            // the port doesn't keep it
            Listener::bind(address, ListenerOptions::new()).await?;
        }
        Ok(address)
    };
    resolved.await.map_err(|source| BindError {
        name: name.to_owned(),
        bind_address: bind_address.to_owned(),
        source,
    })
}

async fn lookup(bind_address: &str) -> io::Result<SocketAddr> {
    if bind_address.is_empty() {
        return Ok(ANY.into());
    }
    let invalid = |why| io::Error::new(io::ErrorKind::InvalidInput, format!("{bind_address}: {why}"));
    let (host, port) = bind_address
        .rsplit_once(':')
        .ok_or_else(|| invalid("missing port in address"))?;
    let port = match port {
        "" => 0,
        port => port.parse().map_err(|_| invalid("invalid port"))?,
    };
    if host.is_empty() {
        return Ok((*ANY.ip(), port).into());
    }
    let ip = host.strip_prefix('[').and_then(|host| host.strip_suffix(']'));
    if ip.is_none() && host.contains(':') {
        return Err(invalid("too many colons in address"));
    }
    let addresses: Vec<_> = (ip.unwrap_or(host), port).to_socket_addrs_async().await?.collect();
    let first = addresses.iter().find(|address| address.is_ipv4());
    let first = first.or(addresses.first()).copied();
    first.ok_or_else(|| invalid("no such host"))
}

/// Every address of the host, of IPv4 too, which Linux and macOS map.
const ANY: SocketAddrV6 = SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 0, 0, 0);

/// A port that can't be bound.
#[derive(Debug, thiserror::Error)]
#[error("failed to start the {name} server on {bind_address}: {source}")]
pub struct BindError {
    name: String,
    bind_address: String,
    source: io::Error,
}

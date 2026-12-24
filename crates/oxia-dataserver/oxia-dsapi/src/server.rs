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
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use compio::net::ToSocketAddrsAsync;
use compio_tls::rustls::ServerConfig;
use grpc_compio::server::{HandlerPanics, Listener, ListenerOptions, Server};
use grpc_compio::service::InterceptorLayer;
use grpc_compio::transport::ServerTlsConfig;
use oxia_auth::{AuthenticationProvider, GrpcAuthenticationDelegator};
use oxia_metrics::grpc::GoMetrics;
use oxia_rpc::grpc::{
    MAX_HEADER_LIST_SIZE, TCP_KEEPALIVE_IDLE, TCP_KEEPALIVE_INTERVAL, TCP_KEEPALIVE_RETRIES,
};
use oxia_rt::Runtime;
use socket2::{Domain, Protocol, Socket, Type};

use crate::error::BindError;

#[cfg(test)]
#[path = "test/server.rs"]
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

/// The most calls that a client may reset before the server takes them up:
/// past it, the server closes the connection with GOAWAY `ENHANCE_YOUR_CALM`
/// (`too_many_resets`). h2's default, 20, is reached when a burst of calls
/// time out at a loaded server, and grpc-go has no such limit; this one still
/// bounds the HTTP/2 rapid reset attack (CVE-2023-44487).
const MAX_PENDING_ACCEPT_RESET_STREAMS: usize = 1024;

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
        .http2_keepalive_min_interval(KEEP_ALIVE_MIN_TIME)
        .http2_keepalive_permit_while_idle(KEEP_ALIVE_PERMIT_WITHOUT_STREAM)
        .http2_max_pending_accept_reset_streams(MAX_PENDING_ACCEPT_RESET_STREAMS)
        .http2_max_header_list_size(MAX_HEADER_LIST_SIZE)
        .http2_soft_max_header_list_size(MAX_HEADER_LIST_SIZE)
        // A panic stops the slot, as that of any of its tasks does: the
        // shards of the call may be half-updated
        .handler_panics(HandlerPanics::Propagate)
        .tcp_keepalive(TCP_KEEPALIVE_IDLE)
        .tcp_keepalive_interval(TCP_KEEPALIVE_INTERVAL)
        .tcp_keepalive_retries(TCP_KEEPALIVE_RETRIES)
        .observer(GoMetrics::Server);
    let mut server = match authentication {
        Some(provider) => server.authenticate(InterceptorLayer::new(
            GrpcAuthenticationDelegator::new(runtime.clone(), provider),
        )),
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

/// The address that `bind_address` names, `host:port`, as Go's `net.Listen`
/// takes it: the host is an IP address, or a name, which binds its first IPv4
/// address, else its first one, or nothing, for every address, as `0.0.0.0`
/// and `[::]` are, of IPv6 and of IPv4; the port is a number, or nothing, for
/// one that the system picks.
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
    let any = || if maps_ipv4() { ANY } else { ANY_IPV4 };
    if bind_address.is_empty() {
        return Ok(SocketAddr::new(any(), 0));
    }
    let invalid = |why| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{bind_address}: {why}"),
        )
    };
    let (host, port) = bind_address
        .rsplit_once(':')
        .ok_or_else(|| invalid("missing port in address"))?;
    let port = match port {
        "" => 0,
        port => port.parse().map_err(|_| invalid("invalid port"))?,
    };
    if host.is_empty() {
        return Ok(SocketAddr::new(any(), port));
    }
    let ip = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'));
    if ip.is_none() && host.contains(':') {
        return Err(invalid("too many colons in address"));
    }
    let addresses: Vec<_> = (ip.unwrap_or(host), port)
        .to_socket_addrs_async()
        .await?
        .collect();
    let first = addresses.iter().find(|address| address.is_ipv4());
    let first = first.or(addresses.first());
    let ip = first.ok_or_else(|| invalid("no such host"))?.ip();
    // As Go does: 0.0.0.0 takes IPv6's clients too
    let ip = if ip.is_unspecified() { any() } else { ip };
    Ok(SocketAddr::new(ip, port))
}

/// Whether the system maps IPv4 into IPv6, so that a socket of IPv6's takes
/// IPv4's clients too: as Go probes it, by binding a socket of IPv6's, with
/// IPv4's clients, to IPv4's loopback.
fn maps_ipv4() -> bool {
    let probe = || -> io::Result<()> {
        let socket = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
        socket.set_only_v6(false)?;
        socket.bind(&SocketAddr::new(Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(), 0).into())
    };
    probe().is_ok()
}

/// Every address of the host, of IPv4 too: [`maps_ipv4`].
const ANY: IpAddr = IpAddr::V6(Ipv6Addr::UNSPECIFIED);

/// Every address of a host without IPv6.
const ANY_IPV4: IpAddr = IpAddr::V4(Ipv4Addr::UNSPECIFIED);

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

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroUsize;

use compio::net::ToSocketAddrsAsync;
use socket2::{Domain, Protocol, Socket, Type};

/// Binds `bind_address` for `count` servers of `name`, one on each core that
/// accepts its connections, and returns their sockets, which listen: each
/// server takes one with `GrpcServer::serve` (oxia-rpc), on its core.
///
/// The address is `host:port`, as Go's `net.Listen` takes it. The host is
/// an IP address, without a zone, or a name, which binds its first IPv4
/// address, else its first one, or nothing, for every address. The port is
/// a number, or nothing, for one that the system picks; Go takes the name
/// of a service too.
///
/// The first socket binds the address as Go's `net.Listen` does: a port that
/// another socket has fails the bind, and the system picks the port that
/// port 0 becomes. Only then does it let the others share its port, with
/// `SO_REUSEPORT`: so another server that starts on the port fails too.
///
pub async fn bind(
    name: &str,
    bind_address: &str,
    count: NonZeroUsize,
) -> Result<Vec<std::net::TcpListener>, StartError> {
    listen(bind_address, count)
        .await
        .map_err(|source| StartError::new(name, bind_address, source))
}

/// The address that `bind_address` names, as [`bind`] takes it, for a server
/// that binds it itself, on several sockets that share its port.
///
/// # Errors
///
/// If it isn't an address, or if the port is taken, as Go's bind fails then:
/// sockets that share a port let another server share it too.
pub async fn resolve(name: &str, bind_address: &str) -> Result<SocketAddr, StartError> {
    let resolved = async {
        let (host, port) = split_host_port(bind_address)?;
        let ip = match host {
            "" => None,
            host => Some(lookup(host, port).await?),
        };
        let (address, dual_stack) = socket_address(ip, port, maps_ipv4());
        if port != 0 {
            let probe = socket(address, dual_stack)?;
            probe.bind(&address.into())?;
            probe.listen(1)?;
        }
        Ok(address)
    };
    let resolved = resolved.await;
    resolved.map_err(|source| StartError::new(name, bind_address, source))
}

/// Binds `address` with `count` sockets that listen on it, as [`bind`]
/// describes: the first as Go's `net.Listen("tcp", address)` does.
async fn listen(address: &str, count: NonZeroUsize) -> io::Result<Vec<std::net::TcpListener>> {
    let (host, port) = split_host_port(address)?;
    let ip = match host {
        "" => None,
        host => Some(lookup(host, port).await?),
    };
    let (address, dual_stack) = socket_address(ip, port, maps_ipv4());
    let first = socket(address, dual_stack)?;
    first.bind(&address.into())?;
    // Only once bound, so that the bind fails as Go's does; and with no other
    // socket to share the port with, the port stays Go's
    if count.get() > 1 {
        first.set_reuse_port(true)?;
    }
    first.listen(BACKLOG)?;
    // The port that the system picked for port 0
    let address = first.local_addr()?;
    let address = address.as_socket().expect("checked: a socket of IP");
    let mut sockets = vec![std::net::TcpListener::from(first)];
    for _ in 1..count.get() {
        let socket = socket(address, dual_stack)?;
        socket.set_reuse_port(true)?;
        socket.bind(&address.into())?;
        socket.listen(BACKLOG)?;
        sockets.push(socket.into());
    }
    Ok(sockets)
}

/// The backlog that Go asks for, which the system caps at its largest.
const BACKLOG: i32 = i32::MAX;

/// A socket of TCP for `address`, with the options of Go's listeners:
/// `SO_REUSEADDR`, and IPv4's clients too, on IPv6's wildcard, when
/// `dual_stack`.
fn socket(address: SocketAddr, dual_stack: bool) -> io::Result<Socket> {
    let socket = Socket::new(
        Domain::for_address(address),
        Type::STREAM,
        Some(Protocol::TCP),
    )?;
    if dual_stack {
        socket.set_only_v6(false)?;
    }
    socket.set_reuse_address(true)?;
    Ok(socket)
}

/// The host and the port of `address`, as Go's `SplitHostPort` splits them,
/// with the port as a number, 0 when it has none. Go takes the name of a
/// service as a port too, and a sign before a number.
pub(super) fn split_host_port(address: &str) -> io::Result<(&str, u16)> {
    // As in Go, the wildcard address, on a port that the system picks
    if address.is_empty() {
        return Ok(("", 0));
    }
    let Some(colon) = address.rfind(':') else {
        return Err(address_error(address, "missing port in address"));
    };
    let (host, open_from, close_from) = if address.starts_with('[') {
        let Some(end) = address.find(']') else {
            return Err(address_error(address, "missing ']' in address"));
        };
        if end + 1 != colon {
            let why = match address.as_bytes().get(end + 1) {
                Some(b':') => "too many colons in address",
                _ => "missing port in address",
            };
            return Err(address_error(address, why));
        }
        (&address[1..end], 1, end + 1)
    } else {
        let host = &address[..colon];
        if host.contains(':') {
            return Err(address_error(address, "too many colons in address"));
        }
        (host, 0, 0)
    };
    if address[open_from..].contains('[') {
        return Err(address_error(address, "unexpected '[' in address"));
    }
    if address[close_from..].contains(']') {
        return Err(address_error(address, "unexpected ']' in address"));
    }
    let port = &address[colon + 1..];
    let digits = port.bytes().all(|byte| byte.is_ascii_digit());
    let port = match port.parse() {
        _ if port.is_empty() => 0,
        Ok(port) if digits => port,
        _ => return Err(address_error(port, "invalid port")),
    };
    Ok((host, port))
}

/// An address that isn't one, as Go's `AddrError` describes it.
pub(super) fn address_error(address: &str, why: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("address {address}: {why}"),
    )
}

/// The IP address that a listener of `host` binds: the address itself, or
/// one that the name resolves to, as Go picks it.
async fn lookup(host: &str, port: u16) -> io::Result<IpAddr> {
    let addresses = (host, port).to_socket_addrs_async().await?;
    let ips: Vec<IpAddr> = addresses.map(|address| address.ip()).collect();
    preferred(&ips).ok_or(io::ErrorKind::NotFound.into())
}

/// The first IPv4 address of `ips`, else the first one.
pub(super) fn preferred(ips: &[IpAddr]) -> Option<IpAddr> {
    let ipv4 = ips.iter().find(|ip| ip.to_canonical().is_ipv4());
    ipv4.or(ips.first()).copied()
}

/// The address that a listener of `ip` and `port` binds, and whether its
/// socket takes IPv4's clients too, as Go decides. A wildcard, or no IP,
/// binds IPv6's wildcard, with IPv4's clients, where the system maps IPv4
/// into IPv6 (`maps_ipv4`), else IPv4's. An IPv4 address mapped into IPv6
/// binds as IPv4's.
pub(super) fn socket_address(ip: Option<IpAddr>, port: u16, maps_ipv4: bool) -> (SocketAddr, bool) {
    match ip.map(|ip| ip.to_canonical()) {
        Some(ip) if !ip.is_unspecified() => (SocketAddr::new(ip, port), false),
        _ if maps_ipv4 => (SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), port), true),
        _ => (SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), port), false),
    }
}

/// Whether the system maps IPv4 into IPv6, so that a socket of IPv6's takes
/// IPv4's clients too: as Go probes it, by binding a socket of IPv6's, with
/// IPv4's clients, to IPv4's loopback.
#[must_use]
pub fn maps_ipv4() -> bool {
    let probe = || -> io::Result<()> {
        let socket = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
        socket.set_only_v6(false)?;
        socket.bind(&SocketAddr::new(Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(), 0).into())
    };
    probe().is_ok()
}

/// Why a server couldn't start: its address couldn't be bound.
#[derive(Debug, thiserror::Error)]
#[error("failed to start the {name} gRPC server on {bind_address}: {source}")]
pub struct StartError {
    /// The name of the server.
    pub name: String,
    /// The address that it was to bind.
    pub bind_address: String,
    /// Why: the address isn't one, or the system refused it.
    pub source: io::Error,
}

impl StartError {
    /// Why the server `name` could not bind `bind_address`: `source`.
    #[must_use]
    pub fn new(name: &str, bind_address: &str, source: io::Error) -> Self {
        StartError {
            name: name.to_owned(),
            bind_address: bind_address.to_owned(),
            source,
        }
    }
}

/// Whether an accept that failed is worth retrying: on the errors that Go's
/// runtime retries itself, `EINTR`, `EAGAIN` and `ECONNABORTED`, though Go
/// retries them at once, and on those that grpc-go retries, which Go 1.27
/// calls temporary: `ECONNRESET`, `EMFILE`, `ENFILE` and `ETIMEDOUT`.
/// `EWOULDBLOCK` is `EAGAIN` on Linux and macOS.
#[must_use]
pub fn is_temporary(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(
            libc::EINTR
                | libc::EAGAIN
                | libc::ECONNABORTED
                | libc::ECONNRESET
                | libc::EMFILE
                | libc::ENFILE
                | libc::ETIMEDOUT
        )
    )
}

#[cfg(test)]
#[path = "test/listener.rs"]
mod tests;

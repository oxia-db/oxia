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

//! The address that a server listens on.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::{Duration, Instant};

use compio::net::ToSocketAddrsAsync;
use grpc_compio::server::{Listener, ListenerOptions};
use oxia_rt::sleep;
use socket2::{Domain, Protocol, Socket, Type};

#[cfg(test)]
#[path = "test/address.rs"]
mod tests;

/// How long a port that is taken has to come free. With io_uring, the kernel closes the sockets of a
/// process that was killed some milliseconds after it is gone: a server that starts again at once
/// finds its port taken.
const TAKEN_PORT_WAIT: Duration = Duration::from_secs(1);

/// How often a port that is taken is tried meanwhile.
const TAKEN_PORT_RETRY: Duration = Duration::from_millis(10);

/// The address that `bind_address` names, `host:port`, as Go's `net.Listen`
/// takes it: the host is an IP address, or a name, which binds its first IPv4
/// address, else its first one, or nothing, for every address, as `0.0.0.0`
/// and `[::]` are, of IPv6 and of IPv4; the port is a number, or nothing, for
/// one that the system picks.
///
/// # Errors
///
/// If it isn't an address, or if the port is still taken after a second: the sockets of the slots
/// share the port, and would let another server share it too.
pub async fn resolve_bind_address(bind_address: &str) -> io::Result<SocketAddr> {
    let address = lookup(bind_address).await?;
    if address.port() != 0 {
        // Its options are Go's: another server that has just closed on
        // the port doesn't keep it
        let deadline = Instant::now() + TAKEN_PORT_WAIT;
        while let Err(error) = Listener::bind(address, ListenerOptions::new()).await {
            if error.kind() != io::ErrorKind::AddrInUse || Instant::now() >= deadline {
                return Err(error);
            }
            sleep(TAKEN_PORT_RETRY).await;
        }
    }
    Ok(address)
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

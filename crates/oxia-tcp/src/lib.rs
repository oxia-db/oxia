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

//! TCP connections as Go's have them, for the servers and the clients of
//! gRPC: their options, and the traits of IO that h2 takes, over TCP or TLS.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use compio::net::{TcpStream, ToSocketAddrsAsync};
use compio_io::compat::AsyncStream;
use compio_tls::TlsStream;
use futures_io::AsyncBufRead;
use socket2::{Domain, Protocol, SockRef, Socket, TcpKeepalive, Type};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// TCP keep-alive as Go's sockets have it: a probe after 15 s without traffic,
/// then every 15 s, until 9 go unanswered and the connection fails.
pub const KEEPALIVE: TcpKeepalive = TcpKeepalive::new()
    .with_time(Duration::from_secs(15))
    .with_interval(Duration::from_secs(15))
    .with_retries(9);

/// Sets the options that Go sets on the connections that it accepts and dials:
/// `TCP_NODELAY`, without which a small message waits for the peer's delayed
/// acknowledgement, and TCP keep-alive. As Go does, it ignores their failure:
/// the connection works without them.
pub fn set_options(stream: &TcpStream) {
    let socket = SockRef::from(stream);
    let _ = socket.set_tcp_nodelay(true);
    let _ = socket.set_tcp_keepalive(&KEEPALIVE);
}

/// A TCP connection with tokio's traits of IO, which h2 takes: compio's
/// buffered stream, as the spike of the transport measured it (D44), behind
/// a shim. It reads out of the stream's buffer, so that h2's buffer needs no
/// zeroing.
#[derive(Debug)]
pub struct TcpIo(Pin<Box<AsyncStream<TcpStream>>>);

impl TcpIo {
    /// Wraps an accepted or dialed connection.
    pub fn new(stream: TcpStream) -> Self {
        TcpIo(Box::pin(AsyncStream::new(stream)))
    }
}

impl AsyncRead for TcpIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let stream = &mut self.0;
        let available = ready!(stream.as_mut().poll_fill_buf(cx))?;
        let len = available.len().min(buf.remaining());
        buf.put_slice(&available[..len]);
        stream.as_mut().consume(len);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for TcpIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        futures_io::AsyncWrite::poll_write(self.0.as_mut(), cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_flush(self.0.as_mut(), cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_close(self.0.as_mut(), cx)
    }
}

/// A TLS connection over TCP, with tokio's traits of IO, which h2 takes:
/// compio-tls's stream, whose traits are those of futures, behind a shim. A
/// peer that closes without TLS's `close_notify` ends the reads, as Go's TLS
/// reports the end of the connection.
#[derive(Debug)]
pub struct TlsIo(TlsStream<TcpStream>);

impl TlsIo {
    /// Wraps a connection, once its handshake is done.
    #[must_use]
    pub fn new(stream: TlsStream<TcpStream>) -> Self {
        TlsIo(stream)
    }
}

impl AsyncRead for TlsIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let unfilled = buf.initialize_unfilled();
        let read = futures_io::AsyncRead::poll_read(Pin::new(&mut self.0), cx, unfilled);
        let len = match ready!(read) {
            Ok(len) => len,
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => 0,
            Err(error) => return Poll::Ready(Err(error)),
        };
        buf.advance(len);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for TlsIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        futures_io::AsyncWrite::poll_write(Pin::new(&mut self.0), cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_flush(Pin::new(&mut self.0), cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_close(Pin::new(&mut self.0), cx)
    }
}

/// The IO of a connection, with hyper's traits.
#[derive(Debug)]
pub struct HyperIo<I>(pub I);

impl<I: AsyncRead + Unpin> hyper::rt::Read for HyperIo<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        let mut bytes = [0; 8192];
        let len = bytes.len().min(buf.remaining());
        let mut read = ReadBuf::new(&mut bytes[..len]);
        ready!(Pin::new(&mut self.0).poll_read(cx, &mut read))?;
        buf.put_slice(read.filled());
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncWrite + Unpin> hyper::rt::Write for HyperIo<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

/// The delay after the first of the accepts that fail in a row: grpc-go's.
const FIRST_DELAY: Duration = Duration::from_millis(5);

/// The longest delay after an accept that failed: grpc-go's.
const MAX_DELAY: Duration = Duration::from_secs(1);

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
    fn new(name: &str, bind_address: &str, source: io::Error) -> Self {
        StartError {
            name: name.to_owned(),
            bind_address: bind_address.to_owned(),
            source,
        }
    }
}

/// Binds `bind_address` for `count` servers of `name`, one on each core that
/// accepts its connections, and returns their sockets, which listen: each
/// server takes one with `oxia_rpc`'s `GrpcServer::serve`, on its core.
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
pub async fn bind(
    name: &str,
    bind_address: &str,
    count: NonZeroUsize,
) -> Result<Vec<std::net::TcpListener>, StartError> {
    listen(bind_address, count)
        .await
        .map_err(|source| StartError::new(name, bind_address, source))
}

/// How long the accept loop waits after an accept that failed, as grpc-go's
/// `Serve`: 5 ms after the first failure, twice as long after each one that
/// follows, up to a second, and 5 ms again once an accept succeeds.
#[derive(Debug, Default)]
pub struct Backoff {
    /// The last delay, or zero since the last accept that succeeded.
    delay: Duration,
}

impl Backoff {
    /// The delay after `error`, or None when the error isn't temporary, and
    /// the server stops accepting.
    pub fn after(&mut self, error: &io::Error) -> Option<Duration> {
        if !is_temporary(error) {
            return None;
        }
        self.delay = if self.delay.is_zero() {
            FIRST_DELAY
        } else {
            (self.delay * 2).min(MAX_DELAY)
        };
        Some(self.delay)
    }

    /// Starts again from the first delay, after an accept that succeeded.
    pub fn reset(&mut self) {
        self.delay = Duration::ZERO;
    }
}

/// Whether an accept that failed is worth retrying: on the errors that Go's
/// runtime retries itself, `EINTR`, `EAGAIN` and `ECONNABORTED`, though Go
/// retries them at once, and on those that grpc-go retries, which Go 1.27
/// calls temporary: `ECONNRESET`, `EMFILE`, `ENFILE` and `ETIMEDOUT`.
/// `EWOULDBLOCK` is `EAGAIN` on Linux and macOS.
fn is_temporary(error: &io::Error) -> bool {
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
fn split_host_port(address: &str) -> io::Result<(&str, u16)> {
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
fn address_error(address: &str, why: &str) -> io::Error {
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
fn preferred(ips: &[IpAddr]) -> Option<IpAddr> {
    let ipv4 = ips.iter().find(|ip| ip.to_canonical().is_ipv4());
    ipv4.or(ips.first()).copied()
}

/// The address that a listener of `ip` and `port` binds, and whether its
/// socket takes IPv4's clients too, as Go decides. A wildcard, or no IP,
/// binds IPv6's wildcard, with IPv4's clients, where the system maps IPv4
/// into IPv6 (`maps_ipv4`), else IPv4's. An IPv4 address mapped into IPv6
/// binds as IPv4's.
fn socket_address(ip: Option<IpAddr>, port: u16, maps_ipv4: bool) -> (SocketAddr, bool) {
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

#[cfg(test)]
mod tests;

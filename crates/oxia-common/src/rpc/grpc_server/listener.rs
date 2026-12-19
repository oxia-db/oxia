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

//! The server of a TCP address, which Go's `grpc_server.go` starts and closes:
//! it accepts connections as grpc-go's `Serve` does, and serves each with
//! [`serve_connection`](super::serve_connection), over TCP or TLS.
//!
//! It binds its address as Go's `net.Listen("tcp", address)` does, so that a
//! configuration binds the same socket in both servers: a wildcard address,
//! such as the default `0.0.0.0`, binds IPv6's, which takes the clients of
//! IPv4 too where the system maps them into IPv6. The connections it accepts
//! have the options of Go's: `TCP_NODELAY`, and TCP keep-alive.
//!
//! Each core of a data server accepts the connections of a port on a socket
//! of its own, with `SO_REUSEPORT` (routing §2): Linux deals the connections
//! out among the sockets, where macOS gives them all to one.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use compio::net::{TcpListener, TcpStream, ToSocketAddrsAsync};
use compio_tls::TlsAcceptor;
use compio_tls::rustls::ServerConfig;
use oxia_runtime::{JoinHandle, Runtime};
use socket2::{Domain, Protocol, Socket, Type};

use tokio::io::{AsyncRead, AsyncWrite};

use super::{Call, ConnectionError, HANDSHAKE_TIMEOUT, Service, serve_connection_from};
use crate::rpc::auth::{AuthenticationProvider, GrpcAuthenticationDelegator};
use crate::rpc::grpc::Status;
use crate::rpc::grpcmetrics::RpcType;
use crate::rpc::tcp::{self, TcpIo, TlsIo};

#[cfg(test)]
mod tests;

/// The delay after the first of the accepts that fail in a row: grpc-go's.
const FIRST_DELAY: Duration = Duration::from_millis(5);

/// The longest delay after an accept that failed: grpc-go's.
const MAX_DELAY: Duration = Duration::from_secs(1);

/// A server of gRPC on a TCP address, as Go's `defaultGrpcServer`.
///
/// [`start`](Self::start) binds it and starts accepting, or
/// [`serve`](Self::serve) starts accepting on a socket that [`bind`] bound
/// for one of the cores that accept on a port. [`close`](Self::close) stops
/// it as grpc-go's `GracefulStop` does. Dropped instead, it stops accepting at
/// once, and its connections stay open until their clients close them.
#[derive(Debug)]
pub struct GrpcServer {
    /// The name that its logs give it.
    name: String,
    /// The address that it listens on.
    address: SocketAddr,
    closing: Rc<Closing>,
    /// The task that accepts the connections, which closes the listener
    /// before it ends.
    accepting: JoinHandle<()>,
}

impl GrpcServer {
    /// Starts a server of `service` on `bind_address`, as Go's
    /// `StartGrpcServer`: it binds the address as [`bind`] does for one
    /// server, and accepts its connections on a task of `runtime`, which
    /// compio runs. See [`serve`](Self::serve) for `tls` and
    /// `authentication`.
    pub async fn start<S: Service>(
        runtime: &Runtime,
        name: &str,
        bind_address: &str,
        service: Rc<S>,
        tls: Option<Arc<ServerConfig>>,
        authentication: Option<Rc<dyn AuthenticationProvider>>,
    ) -> Result<GrpcServer, StartError> {
        let mut sockets = bind(name, bind_address, NonZeroUsize::MIN).await?;
        let socket = sockets.pop().expect("checked: a socket for each server");
        Ok(GrpcServer::serve(
            runtime,
            name,
            socket,
            service,
            tls,
            authentication,
        ))
    }

    /// Starts a server of `service` on `socket`, which listens, as [`bind`]
    /// returns it, and accepts its connections on a task of `runtime`, which
    /// compio runs.
    ///
    /// With `tls`, a connection starts TLS before HTTP/2, both within the 120
    /// s that grpc-go gives each. With `authentication`, the token of each
    /// call is checked before `service` sees it, as Go's interceptors do: a
    /// call that the provider refuses ends with `Unauthenticated`.
    pub fn serve<S: Service>(
        runtime: &Runtime,
        name: &str,
        socket: std::net::TcpListener,
        service: Rc<S>,
        tls: Option<Arc<ServerConfig>>,
        authentication: Option<Rc<dyn AuthenticationProvider>>,
    ) -> GrpcServer {
        let address = socket.local_addr().expect("a bound socket has an address");
        if tls.is_none() {
            let auth = authentication
                .map(|provider| GrpcAuthenticationDelegator::new(runtime.clone(), provider));
            return match auth {
                None => GrpcServer::on_grpc_compio(runtime, name, socket, address, service),
                Some(delegator) => {
                    let service = Rc::new(Authenticated { delegator, service });
                    GrpcServer::on_grpc_compio(runtime, name, socket, address, service)
                }
            };
        }
        // compio's drivers of Unix keep no state of a socket: they only make it
        // non-blocking, where they poll
        let listener = TcpListener::from_std(socket).expect("compio takes any socket of Unix");
        let listener = Tcp { listener, address };
        let tls = Tls(tls.map(TlsAcceptor::from));
        GrpcServer::accepting(runtime, name, listener, service, tls, authentication)
    }

    /// Starts a server of `service` on the connections of `listener`, which
    /// it accepts on a task of `runtime`, as [`serve`](Self::serve) does on a
    /// socket, without TLS: the connections of a simulation, in memory.
    pub fn serve_on<S, L>(
        runtime: &Runtime,
        name: &str,
        listener: L,
        service: Rc<S>,
        authentication: Option<Rc<dyn AuthenticationProvider>>,
    ) -> GrpcServer
    where
        S: Service,
        L: Listener,
        L::Stream: AsyncRead + AsyncWrite + Unpin,
    {
        GrpcServer::accepting(runtime, name, listener, service, Plain, authentication)
    }

    /// Serves `service` on `socket` with grpc-compio, which accepts its
    /// connections, as grpc-go's server does, with h2's windows of 65,535
    /// bytes, and stops as [`close`](Self::close) says.
    fn on_grpc_compio<S: Service>(
        runtime: &Runtime,
        name: &str,
        socket: std::net::TcpListener,
        address: SocketAddr,
        service: Rc<S>,
    ) -> GrpcServer {
        let service = Rc::new(OnRuntime {
            runtime: runtime.clone(),
            service,
        });
        let listener =
            grpc_compio::transport::Listener::from_std(socket).expect("a socket that listens");
        let server = grpc_compio::transport::Server::builder()
            .initial_stream_window_size(65_535)
            .initial_connection_window_size(65_535)
            .handshake_timeout(HANDSHAKE_TIMEOUT)
            .observer(super::on_grpc_compio::GoMetrics);
        let router = S::grpc_compio_router(&service, server);
        let closing = Rc::<Closing>::default();
        let waiter = Closing::waiter(&closing);
        let server_name = name.to_owned();
        let accepting = runtime.spawn(async move {
            let closed = async { waiter.closed().await };
            if let Err(error) = router.serve_with_listener(listener, closed).await {
                tracing::warn!(grpc_server = %server_name, %error, "Grpc server failed");
            }
            drop(waiter);
        });
        tracing::info!(grpc_server = %name, bind_address = %address, "Started Grpc server");
        GrpcServer {
            name: name.to_owned(),
            address,
            closing,
            accepting,
        }
    }

    fn accepting<S, L, H>(
        runtime: &Runtime,
        name: &str,
        listener: L,
        service: Rc<S>,
        handshake: H,
        authentication: Option<Rc<dyn AuthenticationProvider>>,
    ) -> GrpcServer
    where
        S: Service,
        L: Listener,
        H: Handshake<L::Stream>,
    {
        let address = listener.local_addr();
        let closing = Rc::<Closing>::default();
        let accepting = match authentication {
            None => runtime.spawn(accept_loop(
                runtime.clone(),
                name.to_owned(),
                address,
                listener,
                service,
                handshake,
                Rc::clone(&closing),
            )),
            Some(provider) => runtime.spawn(accept_loop(
                runtime.clone(),
                name.to_owned(),
                address,
                listener,
                Rc::new(Authenticated {
                    delegator: GrpcAuthenticationDelegator::new(runtime.clone(), provider),
                    service,
                }),
                handshake,
                Rc::clone(&closing),
            )),
        };
        tracing::info!(grpc_server = %name, bind_address = %address, "Started Grpc server");
        GrpcServer {
            name: name.to_owned(),
            address,
            closing,
            accepting,
        }
    }

    /// The port that the server listens on.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.address.port()
    }

    /// Stops the server as grpc-go's `GracefulStop` does: it stops accepting
    /// and closes its listener, tells the client of each connection to open
    /// no more calls, with a GOAWAY, and waits for the calls open then to end.
    /// Once it returns, the port is free.
    pub async fn close(self) {
        self.closing.close();
        // On its own: the accept loop's waiter exists only once its task has
        // run, and the task holds the listener until it ends
        self.accepting.await;
        self.closing.ended().await;
        tracing::info!(
            grpc_server = %self.name,
            bind_address = %self.address,
            "Stopped Grpc server"
        );
    }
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
/// server takes one with [`GrpcServer::serve`], on its core.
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

/// What a [`GrpcServer`] accepts its connections from, in place of a socket
/// of TCP: the connections in memory of a simulation.
pub trait Listener: 'static {
    /// A connection that it accepts.
    type Stream: 'static;

    /// The address that it listens on, which the server's logs and
    /// [`port`](GrpcServer::port) give.
    fn local_addr(&self) -> SocketAddr;

    /// The next connection, and the address of its client. An error that the
    /// system calls temporary, such as `EMFILE`, is retried after a backoff,
    /// as grpc-go's `Serve` does; any other stops the server.
    fn accept(&self) -> impl Future<Output = io::Result<(Self::Stream, SocketAddr)>>;

    /// Stops listening, once the server stops accepting.
    fn close(self) -> impl Future<Output = ()>;
}

/// Accepts the connections of `listener`, and serves each on a task of its
/// own, after `handshake`, until the server closes or an accept fails for
/// good, as grpc-go's `Serve` does. It then closes `listener`.
async fn accept_loop<S: Service, L: Listener, H: Handshake<L::Stream>>(
    runtime: Runtime,
    name: String,
    address: SocketAddr,
    listener: L,
    service: Rc<S>,
    handshake: H,
    closing: Rc<Closing>,
) {
    let waiter = Closing::waiter(&closing);
    let mut backoff = Backoff::default();
    loop {
        let error = match waiter.unless_closed(listener.accept()).await {
            None => break,
            Some(Ok((stream, peer))) => {
                backoff.reset();
                let waiter = Closing::waiter(&closing);
                let service = Rc::clone(&service);
                let connection =
                    handshake
                        .clone()
                        .serve(runtime.clone(), stream, peer, service, waiter);
                runtime.spawn(connection).detach();
                continue;
            }
            Some(Err(error)) => error,
        };
        let Some(delay) = backoff.after(&error) else {
            tracing::error!(
                grpc_server = %name,
                bind_address = %address,
                %error,
                "Failed to serve"
            );
            break;
        };
        tracing::debug!(
            grpc_server = %name,
            bind_address = %address,
            %error,
            ?delay,
            "Accept failed, retrying"
        );
        if waiter.unless_closed(runtime.sleep(delay)).await.is_none() {
            break;
        }
    }
    listener.close().await;
}

/// What a connection goes through before its calls are served.
trait Handshake<T>: Clone + 'static {
    /// Serves the calls of the connection `stream` from `peer`, until the
    /// connection ends or the server closes.
    fn serve<S: Service>(
        self,
        runtime: Runtime,
        stream: T,
        peer: SocketAddr,
        service: Rc<S>,
        waiter: Waiter,
    ) -> impl Future<Output = ()>;
}

/// TLS, if any, on a connection of TCP.
#[derive(Clone)]
struct Tls(Option<TlsAcceptor>);

impl Handshake<TcpStream> for Tls {
    async fn serve<S: Service>(
        self,
        runtime: Runtime,
        stream: TcpStream,
        peer: SocketAddr,
        service: Rc<S>,
        waiter: Waiter,
    ) {
        let served = match self.0 {
            None => {
                let io = TcpIo::new(stream);
                serve_connection_from(runtime, io, Some(peer), service, waiter.closed()).await
            }
            Some(acceptor) => {
                let handshake = runtime.timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream));
                let stream = match waiter.unless_closed(handshake).await {
                    None => return,
                    Some(Ok(Ok(stream))) => stream,
                    Some(Ok(Err(error))) => {
                        // grpc-go logs these at its level of warnings, which
                        // Oxia's logger doesn't print
                        tracing::debug!(%peer, %error, "Failed to complete security handshake");
                        return;
                    }
                    Some(Err(_)) => {
                        tracing::debug!(%peer, "Failed to complete security handshake in time");
                        return;
                    }
                };
                let io = TlsIo::new(stream);
                serve_connection_from(runtime, io, Some(peer), service, waiter.closed()).await
            }
        };
        log_failure(peer, served);
    }
}

/// None: HTTP/2 from the first byte.
#[derive(Clone)]
struct Plain;

impl<I: AsyncRead + AsyncWrite + Unpin + 'static> Handshake<I> for Plain {
    async fn serve<S: Service>(
        self,
        runtime: Runtime,
        stream: I,
        peer: SocketAddr,
        service: Rc<S>,
        waiter: Waiter,
    ) {
        let served =
            serve_connection_from(runtime, stream, Some(peer), service, waiter.closed()).await;
        log_failure(peer, served);
    }
}

fn log_failure(peer: SocketAddr, served: Result<(), ConnectionError>) {
    if let Err(error) = served {
        // grpc-go logs these at its level of information, which it doesn't
        // print unless asked to
        tracing::debug!(%peer, %error, "Connection failed");
    }
}

/// A service whose calls grpc-compio runs, as tasks of `runtime`: the panic of
/// one stops the core, as that of any of its tasks does.
struct OnRuntime<S> {
    runtime: Runtime,
    service: Rc<S>,
}

impl<S: Service> Service for OnRuntime<S> {
    fn grpc_compio_router<T: Service>(
        service: &Rc<T>,
        server: grpc_compio::transport::Server,
    ) -> grpc_compio::transport::Router {
        S::grpc_compio_router(service, server)
    }

    async fn call<'a>(&'a self, call: Call<'a>) -> Status {
        self.runtime.record_panics(self.service.call(call)).await
    }

    fn rpc_type(&self, method: &str) -> Option<RpcType> {
        self.service.rpc_type(method)
    }
}

/// A service whose calls are checked by an interceptor of the authentication
/// first, as grpc-go chains Go's.
struct Authenticated<S> {
    delegator: GrpcAuthenticationDelegator,
    service: Rc<S>,
}

impl<S: Service> Service for Authenticated<S> {
    fn grpc_compio_router<T: Service>(
        service: &Rc<T>,
        server: grpc_compio::transport::Server,
    ) -> grpc_compio::transport::Router {
        S::grpc_compio_router(service, server)
    }

    async fn call<'a>(&'a self, call: Call<'a>) -> Status {
        let intercepted = self.delegator.intercept(call.metadata(), call.peer());
        if let Err(status) = intercepted.await {
            return status;
        }
        self.service.call(call).await
    }

    fn rpc_type(&self, method: &str) -> Option<RpcType> {
        self.service.rpc_type(method)
    }
}

/// A socket of TCP, whose connections get the options that Go sets on the
/// connections it accepts.
struct Tcp {
    listener: TcpListener,
    address: SocketAddr,
}

impl Listener for Tcp {
    type Stream = TcpStream;

    fn local_addr(&self) -> SocketAddr {
        self.address
    }

    async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (stream, peer) = self.listener.accept().await?;
        tcp::set_options(&stream);
        Ok((stream, peer))
    }

    async fn close(self) {
        // An accept that was cancelled holds the listener until the
        // cancellation completes, and closing waits for it: the port is free
        // once the task ends. Go ignores the failure of a close, which leaves
        // nothing to undo.
        let _ = self.listener.close().await;
    }
}

/// How long the accept loop waits after an accept that failed, as grpc-go's
/// `Serve`: 5 ms after the first failure, twice as long after each one that
/// follows, up to a second, and 5 ms again once an accept succeeds.
#[derive(Debug, Default)]
pub(crate) struct Backoff {
    /// The last delay, or zero since the last accept that succeeded.
    delay: Duration,
}

impl Backoff {
    /// The delay after `error`, or None when the error isn't temporary, and
    /// the server stops accepting.
    pub(crate) fn after(&mut self, error: &io::Error) -> Option<Duration> {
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
    pub(crate) fn reset(&mut self) {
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
fn maps_ipv4() -> bool {
    let probe = || -> io::Result<()> {
        let socket = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
        socket.set_only_v6(false)?;
        socket.bind(&SocketAddr::new(Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(), 0).into())
    };
    probe().is_ok()
}

/// The close of a server, which its accept loop and its connections wait for.
///
/// The server owns it, and closes it. The accept loop and each connection
/// borrow it through a [`Waiter`] of their own, which waits for the close, and
/// which the server, once closed, waits for until it is dropped. They all run
/// on the server's core, one at a time, and none holds the borrow across an
/// await: a `RefCell` is all the guard it needs.
#[derive(Debug, Default)]
struct Closing(RefCell<Waiters>);

/// The waiters of a close.
#[derive(Debug, Default)]
struct Waiters {
    /// Whether the server closed.
    closed: bool,
    /// The task of each waiter, by the waiter's id, once it has waited.
    tasks: BTreeMap<u64, Option<Waker>>,
    /// The id of the next waiter.
    next: u64,
    /// The task that closes the server, while waiters remain.
    closer: Option<Waker>,
}

impl Closing {
    /// A new waiter of the close of `closing`, which the close waits for until
    /// it is dropped.
    fn waiter(closing: &Rc<Closing>) -> Waiter {
        let mut waiters = closing.0.borrow_mut();
        let id = waiters.next;
        waiters.next += 1;
        waiters.tasks.insert(id, None);
        Waiter {
            closing: Rc::clone(closing),
            id,
        }
    }

    /// Closes the server: wakes the waiters.
    fn close(&self) {
        let mut waiters = self.0.borrow_mut();
        waiters.closed = true;
        for waker in waiters.tasks.values_mut().filter_map(Option::take) {
            waker.wake();
        }
    }

    /// Completes once no waiter remains.
    async fn ended(&self) {
        poll_fn(|cx| {
            let mut waiters = self.0.borrow_mut();
            if waiters.tasks.is_empty() {
                return Poll::Ready(());
            }
            waiters.closer = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

/// A task that waits for the close of its server: the accept loop, or a
/// connection. Dropped, it tells the server that it ended.
#[derive(Debug)]
struct Waiter {
    closing: Rc<Closing>,
    id: u64,
}

impl Waiter {
    /// Completes once the server closes.
    async fn closed(&self) {
        poll_fn(|cx| self.poll_closed(cx)).await;
    }

    /// Runs `future` until it completes, or until the server closes, and then
    /// returns None.
    async fn unless_closed<F: Future>(&self, future: F) -> Option<F::Output> {
        let mut future = pin!(future);
        poll_fn(|cx| match self.poll_closed(cx) {
            Poll::Ready(()) => Poll::Ready(None),
            Poll::Pending => future.as_mut().poll(cx).map(Some),
        })
        .await
    }

    fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut waiters = self.closing.0.borrow_mut();
        if waiters.closed {
            return Poll::Ready(());
        }
        match waiters.tasks.entry(self.id).or_default() {
            Some(waker) => waker.clone_from(cx.waker()),
            task => *task = Some(cx.waker().clone()),
        }
        Poll::Pending
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        let mut waiters = self.closing.0.borrow_mut();
        waiters.tasks.remove(&self.id);
        if waiters.tasks.is_empty()
            && let Some(closer) = waiters.closer.take()
        {
            closer.wake();
        }
    }
}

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
//! [`serve_connection`](crate::grpc_server::serve_connection), over TCP or TLS.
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
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use compio::net::{TcpListener, TcpStream};
use compio_tls::TlsAcceptor;
use compio_tls::rustls::ServerConfig;
use oxia_runtime::{JoinHandle, Runtime};

use tokio::io::{AsyncRead, AsyncWrite};

use crate::grpc_server::{
    Call, ConnectionError, HANDSHAKE_TIMEOUT, Service, serve_connection_from,
};
use crate::grpcmetrics::RpcType;
use oxia_auth::{AuthenticationProvider, GrpcAuthenticationDelegator};
use oxia_grpc::Status;
use oxia_tcp::{self as tcp, Backoff, StartError, TcpIo, TlsIo, bind};

#[cfg(test)]
mod tests;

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

/// A service whose calls are checked by an interceptor of the authentication
/// first, as grpc-go chains Go's.
struct Authenticated<S> {
    delegator: GrpcAuthenticationDelegator,
    service: Rc<S>,
}

impl<S: Service> Service for Authenticated<S> {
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

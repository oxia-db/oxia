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
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use compio_tls::rustls::ServerConfig;
use oxia_runtime::{JoinHandle, Runtime};
use tokio::io::{AsyncRead, AsyncWrite};

use super::accept::{Authenticated, Listener, accept_loop};
use super::bind::bind;
use super::closing::Closing;
use crate::rpc::auth::{AuthenticationProvider, GrpcAuthenticationDelegator};
use crate::rpc::grpc::MAX_HEADER_LIST_SIZE;
use crate::rpc::grpc_server::{HANDSHAKE_TIMEOUT, Service};

/// The target of the logs of the module, its path before its split into
/// files, which the logs keep.
pub(super) const LOG_TARGET: &str = "oxia_common::rpc::grpc_server::listener";

/// The most often that a client may ping the server: Go's
/// `defaultGrpcServerKeepAliveMinTime`. Oxia's clients ping every 10 s; a
/// client that pings more often is sent GOAWAY `too_many_pings`.
pub(super) const KEEP_ALIVE_MIN_TIME: Duration = Duration::from_secs(5);

/// Whether a client may ping with no call open: Go's
/// `defaultGrpcServerKeepPermitWithoutStream`. Oxia's clients ping while idle.
const KEEP_ALIVE_PERMIT_WITHOUT_STREAM: bool = true;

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
    pub(super) address: SocketAddr,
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
        let auth = authentication
            .map(|provider| GrpcAuthenticationDelegator::new(runtime.clone(), provider));
        match auth {
            None => GrpcServer::on_grpc_compio(runtime, name, socket, address, service, tls),
            Some(delegator) => {
                let service = Rc::new(Authenticated { delegator, service });
                GrpcServer::on_grpc_compio(runtime, name, socket, address, service, tls)
            }
        }
    }

    /// Starts a server of `service` on the connections of `listener`, which
    /// it accepts on a task of `runtime`, as [`serve`](Self::serve) does on a
    /// socket, without TLS or authentication: the connections of a
    /// simulation, in memory.
    pub fn serve_on<S, L>(runtime: &Runtime, name: &str, listener: L, service: Rc<S>) -> GrpcServer
    where
        S: Service,
        L: Listener,
        L::Stream: AsyncRead + AsyncWrite + Unpin,
    {
        let address = listener.local_addr();
        let closing = Rc::<Closing>::default();
        let accepting = runtime.spawn(accept_loop(
            runtime.clone(),
            name.to_owned(),
            address,
            listener,
            service,
            Rc::clone(&closing),
        ));
        tracing::info!(target: LOG_TARGET, grpc_server = %name, bind_address = %address, "Started Grpc server");
        GrpcServer {
            name: name.to_owned(),
            address,
            closing,
            accepting,
        }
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
        tls: Option<Arc<ServerConfig>>,
    ) -> GrpcServer {
        let listener =
            grpc_compio::server::Listener::from_std(socket).expect("a socket that listens");
        let server = grpc_compio::transport::Server::builder()
            .initial_stream_window_size(65_535)
            .initial_connection_window_size(65_535)
            .handshake_timeout(HANDSHAKE_TIMEOUT)
            // The pings that Go's EnforcementPolicy allows
            .http2_keepalive_min_time(KEEP_ALIVE_MIN_TIME)
            .http2_keepalive_permit_without_stream(KEEP_ALIVE_PERMIT_WITHOUT_STREAM)
            .http2_max_header_list_size(MAX_HEADER_LIST_SIZE)
            .http2_soft_max_header_list_size(MAX_HEADER_LIST_SIZE)
            // A panic stops the core, as that of any of its tasks does: the
            // shards of the call may be half-updated
            .handler_panics(grpc_compio::server::HandlerPanics::Propagate)
            .observer(crate::rpc::grpc_server::on_grpc_compio::GoMetrics);
        let mut server = crate::rpc::tcp::accept_with_go_keepalive(server);
        if let Some(tls) = tls {
            let tls = grpc_compio::transport::ServerTlsConfig::from_rustls(tls);
            server = server
                .tls_config(tls)
                .expect("a rustls configuration of its own is a valid one");
        }
        let router = server.fallback(crate::rpc::grpc_server::on_grpc_compio::Adapter(service));
        let closing = Rc::<Closing>::default();
        let waiter = Closing::waiter(&closing);
        let server_name = name.to_owned();
        let accepting = runtime.spawn(async move {
            let closed = async { waiter.closed().await };
            if let Err(error) = router.serve_with_listener(listener, closed).await {
                tracing::error!(target: LOG_TARGET,
                    grpc_server = %server_name,
                    bind_address = %address,
                    %error,
                    "Failed to serve"
                );
            }
            drop(waiter);
        });
        tracing::info!(target: LOG_TARGET, grpc_server = %name, bind_address = %address, "Started Grpc server");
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
        tracing::info!(target: LOG_TARGET,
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
    pub(super) fn new(name: &str, bind_address: &str, source: io::Error) -> Self {
        StartError {
            name: name.to_owned(),
            bind_address: bind_address.to_owned(),
            source,
        }
    }
}

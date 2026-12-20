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

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;

use oxia_runtime::Runtime;
use tokio::io::{AsyncRead, AsyncWrite};

use super::closing::Closing;
use super::server::LOG_TARGET;
use crate::rpc::auth::GrpcAuthenticationDelegator;
use crate::rpc::grpc::Status;
use crate::rpc::grpc_server::{Call, ConnectionError, Service, serve_connection_from};
use crate::rpc::grpcmetrics::RpcType;
use crate::time::backoff::new_accept_back_off;

/// What a [`GrpcServer`] accepts its connections from, in place of a socket
/// of TCP: the connections in memory of a simulation.
///
/// [`GrpcServer`]: crate::rpc::grpc_server::GrpcServer
pub trait Listener: 'static {
    /// A connection that it accepts.
    type Stream: 'static;

    /// The address that it listens on, which the server's logs and
    /// [`port`](crate::rpc::grpc_server::GrpcServer::port) give.
    fn local_addr(&self) -> SocketAddr;

    /// The next connection, and the address of its client. An error that the
    /// system calls temporary, such as `EMFILE`, is retried after a backoff,
    /// as grpc-go's `Serve` does; any other stops the server.
    fn accept(&self) -> impl Future<Output = io::Result<(Self::Stream, SocketAddr)>>;

    /// Stops listening, once the server stops accepting.
    fn close(self) -> impl Future<Output = ()>;
}

/// Accepts the connections of `listener`, and serves each on a task of its
/// own, until the server closes or an accept fails for
/// good, as grpc-go's `Serve` does. It then closes `listener`.
pub(super) async fn accept_loop<S, L>(
    runtime: Runtime,
    name: String,
    address: SocketAddr,
    listener: L,
    service: Rc<S>,
    closing: Rc<Closing>,
) where
    S: Service,
    L: Listener,
    L::Stream: AsyncRead + AsyncWrite + Unpin,
{
    let waiter = Closing::waiter(&closing);
    let mut backoff = new_accept_back_off();
    loop {
        let error = match waiter.unless_closed(listener.accept()).await {
            None => break,
            Some(Ok((stream, peer))) => {
                backoff = new_accept_back_off();
                let waiter = Closing::waiter(&closing);
                let service = Rc::clone(&service);
                let task_runtime = runtime.clone();
                let connection = async move {
                    let closed = waiter.closed();
                    let served =
                        serve_connection_from(task_runtime, stream, Some(peer), service, closed)
                            .await;
                    log_failure(peer, served);
                };
                runtime.spawn(connection).detach();
                continue;
            }
            Some(Err(error)) => error,
        };
        if !is_temporary(&error) {
            tracing::error!(target: LOG_TARGET,
                grpc_server = %name,
                bind_address = %address,
                %error,
                "Failed to serve"
            );
            break;
        }
        let delay = backoff.next().expect("the backoff of accepts never ends");
        tracing::debug!(target: LOG_TARGET,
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

fn log_failure(peer: SocketAddr, served: Result<(), ConnectionError>) {
    // grpc-go logs these at its level of information, which it doesn't print
    // unless asked to
    let _ = served.inspect_err(|error| {
        tracing::debug!(target: LOG_TARGET, %peer, %error, "Connection failed");
    });
}

/// A service whose calls are checked by an interceptor of the authentication
/// first, as grpc-go chains Go's.
pub(super) struct Authenticated<S> {
    pub(super) delegator: GrpcAuthenticationDelegator,
    pub(super) service: Rc<S>,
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

/// Whether an accept that failed is worth retrying: on the errors that Go's
/// runtime retries itself, `EINTR`, `EAGAIN` and `ECONNABORTED`, though Go
/// retries them at once, and on those that grpc-go retries, which Go 1.27
/// calls temporary: `ECONNRESET`, `EMFILE`, `ENFILE` and `ETIMEDOUT`.
/// `EWOULDBLOCK` is `EAGAIN` on Linux and macOS.
pub(crate) fn is_temporary(error: &io::Error) -> bool {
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

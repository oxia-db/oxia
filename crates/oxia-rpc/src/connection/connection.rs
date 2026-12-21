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

use std::cell::{Cell, RefCell};
use std::fmt;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::time::Duration;

use buffa::{EnumValue, Message};
use bytes::Bytes;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use http::HeaderMap;
use http::uri::Authority;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse};
use oxia_rt::{JoinHandle, Runtime};

use super::client_stream::{ClientStream, decode};
use crate::grpc::MAX_GRPC_FRAME_SIZE;
use crate::grpc::MAX_HEADER_LIST_SIZE;
use crate::grpcmetrics::{self, MethodMetrics, RpcType};
use crate::metadata::{MetadataValueSupplier, with_outgoing_metadata};
use crate::proxy;
use oxia_error::{Code, Status};
use oxia_http::tcp;
use oxia_tls::ClientTlsConfig;

/// The prefix of a target that is dialed with TLS: Go's `AddressSchemaTLS`.
pub const ADDRESS_SCHEMA_TLS: &str = "tls://";

/// How long the connection waits without reading anything before it pings
/// the server: Go's `defaultGrpcClientKeepAliveTime`.
const DEFAULT_GRPC_CLIENT_KEEP_ALIVE_TIME: Duration = Duration::from_secs(10);

/// How long the connection waits for anything to read after a ping, before
/// it fails: Go's `defaultGrpcClientKeepAliveTimeout`.
const DEFAULT_GRPC_CLIENT_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(3);

/// The longest that a dial takes before it fails: grpc-go's
/// `minConnectTimeout`.
const MIN_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// The cadence of the checks of the server's health: Go's
/// `defaultConnectionHealthInterval`.
const DEFAULT_CONNECTION_HEALTH_INTERVAL: Duration = Duration::from_secs(10);

/// The deadline of a check of the server's health: Go's
/// `defaultConnectionHealthPingTimeout`.
const DEFAULT_CONNECTION_HEALTH_PING_TIMEOUT: Duration = Duration::from_secs(10);

/// The checks that fail in a row after which the connection is broken: Go's
/// `connectionHealthFailureThreshold`.
const CONNECTION_HEALTH_FAILURE_THRESHOLD: u32 = 3;

/// The method that checks the server's health.
const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

const USER_AGENT_VALUE: &str = concat!("grpc-rust-oxia/", env!("CARGO_PKG_VERSION"));

/// What a connection calls, with its target, once it is broken: Go's
/// `connectionFailureCallback`.
pub(crate) type ConnectionFailureCallback = Rc<dyn Fn(&str)>;

/// A connection to the server of a target, as Go's `connection`, on which
/// calls go: grpc-compio's channel, with the checks of the server's health.
///
/// It stays on the core that made it.
pub struct Connection {
    runtime: Runtime,
    target: String,
    metadata: Option<MetadataValueSupplier>,
    on_failure: ConnectionFailureCallback,
    /// The channel that the calls go on, or the status that they fail with
    /// when TLS refuses the server name, as grpc-go's handshake fails them.
    channel: Result<Channel, Status>,
    health_ping_timeout: Duration,
    closed: Cell<bool>,
    /// Whether the checks of the server's health have broken the connection.
    disconnected: Cell<bool>,
    /// The task that checks the server's health, until the connection
    /// closes.
    health: RefCell<Option<JoinHandle<()>>>,
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("target", &self.target)
            .field("closed", &self.closed.get())
            .finish_non_exhaustive()
    }
}

impl Connection {
    /// A connection to `target`, as Go's `newConnection`: `host:port`, which
    /// it dials when a call first needs it, looking the host up on each
    /// dial. Each call gets the metadata of `metadata` too, and `on_failure`
    /// is told once the checks of the server's health break the connection.
    ///
    /// It dials with `tls`, as grpc-go does with the credentials of a
    /// configuration; else a target of TLS, `tls://host:port`, with
    /// [`ClientTlsConfig::system`]; else without TLS.
    ///
    /// # Errors
    ///
    /// `InvalidArgument` for a target that isn't `host:port`.
    pub(crate) fn new(
        runtime: &Runtime,
        target: &str,
        tls: Option<ClientTlsConfig>,
        metadata: Option<MetadataValueSupplier>,
        on_failure: ConnectionFailureCallback,
    ) -> Result<Rc<Connection>, Status> {
        Connection::with_health_config(
            runtime,
            target,
            tls,
            metadata,
            on_failure,
            DEFAULT_CONNECTION_HEALTH_INTERVAL,
            DEFAULT_CONNECTION_HEALTH_PING_TIMEOUT,
        )
    }

    /// As [`new`](Self::new), with the cadence and the deadline of the checks
    /// of the server's health, as Go's `newConnectionWithHealthConfig`.
    pub(crate) fn with_health_config(
        runtime: &Runtime,
        target: &str,
        tls: Option<ClientTlsConfig>,
        metadata: Option<MetadataValueSupplier>,
        on_failure: ConnectionFailureCallback,
        health_interval: Duration,
        health_ping_timeout: Duration,
    ) -> Result<Rc<Connection>, Status> {
        tracing::debug!(component = "rpc-connection", %target, "Creating new GRPC connection");
        let (address, tls) = match target.strip_prefix(ADDRESS_SCHEMA_TLS) {
            Some(address) => (address, Some(tls.unwrap_or_else(ClientTlsConfig::system))),
            None => (target, tls),
        };
        let authority = address
            .parse::<Authority>()
            .ok()
            .filter(|authority| authority.port().is_some() && !authority.as_str().contains('@'));
        let Some(authority) = authority else {
            let message = format!("error connecting to {target}: not a host:port");
            return Err(Status::new(Code::InvalidArgument, message));
        };
        let tls = tls.map(|mut tls| {
            if tls.server_name.is_empty() {
                let host = authority.host();
                let host = host.trim_start_matches('[').trim_end_matches(']');
                host.clone_into(&mut tls.server_name);
            }
            tls
        });
        let channel = endpoint(&authority, tls.as_ref())
            .map(|endpoint| endpoint.connect_lazy())
            .map_err(|error| {
                let message = format!(
                    "connection error: desc = \"transport: authentication handshake failed: \
                     {error}\""
                );
                Status::new(Code::Unavailable, message)
            });
        // The faults of the calls of a simulated cluster (`rpc::sim_faults`)
        #[cfg(compio_sim)]
        let channel = channel.map(|channel| channel.layer(crate::sim_faults::ClientFaults));
        let connection = Rc::new(Connection {
            runtime: runtime.clone(),
            target: target.to_owned(),
            metadata,
            on_failure,
            channel,
            health_ping_timeout,
            closed: Cell::new(false),
            disconnected: Cell::new(false),
            health: RefCell::new(None),
        });
        let health =
            health_check_loop(runtime.clone(), Rc::downgrade(&connection), health_interval);
        *connection.health.borrow_mut() = Some(runtime.spawn(health));
        Ok(connection)
    }

    /// The target of the connection.
    pub fn target(&self) -> &str {
        &self.target
    }

    /// Calls the unary `method`, `/<service>/<method>`, with `request`, and
    /// returns the response, as grpc-go's `Invoke`. The call carries
    /// `metadata`, and fails with `DeadlineExceeded` if it hasn't completed
    /// within `timeout`.
    ///
    /// # Errors
    ///
    /// The status that the call ends with, as [`ClientStream`] describes, and
    /// `Internal` when the server answers with no message or more than one.
    pub async fn invoke(
        &self,
        method: &str,
        request: Bytes,
        metadata: HeaderMap,
        timeout: Option<Duration>,
    ) -> Result<Bytes, Status> {
        let metrics = grpcmetrics::method_metrics(true, RpcType::Unary, method);
        metrics.started();
        metrics.sent();
        let response = async {
            let stream = self.open(method, metadata, timeout, None).await?;
            stream.send_msg(request).await?;
            stream.close_send();
            stream.recv_single().await
        };
        let response = response.await;
        if response.is_ok() {
            metrics.received();
        }
        metrics.handled_with(response.as_ref().map_or_else(Status::code, |_| Code::Ok));
        response
    }

    /// Opens a stream of `method`, `/<service>/<method>`, as grpc-go's
    /// `NewStream`: once the headers of its request go out, it returns. The
    /// call carries `metadata`, and fails with `DeadlineExceeded` if it hasn't
    /// completed within `timeout`.
    ///
    /// Its metrics count it as a call of `rpc_type`, as Go's interceptor of the
    /// streams does: its messages, and how it ends, once a receive gives its
    /// end.
    ///
    /// # Errors
    ///
    /// `Canceled` once the connection is closed, `Unavailable` when the
    /// server can't be dialed, `DeadlineExceeded` when the timeout passes
    /// first, and `Internal` for a method or metadata that can't go in the
    /// headers of HTTP/2.
    pub async fn new_stream(
        &self,
        method: &str,
        rpc_type: RpcType,
        metadata: HeaderMap,
        timeout: Option<Duration>,
    ) -> Result<ClientStream, Status> {
        let metrics = grpcmetrics::method_metrics(true, rpc_type, method);
        metrics.started();
        let opened = self
            .open(method, metadata, timeout, Some(Rc::clone(&metrics)))
            .await;
        if let Err(status) = &opened {
            metrics.handled_with(status.code());
        }
        opened
    }

    async fn open(
        &self,
        method: &str,
        mut metadata: HeaderMap,
        timeout: Option<Duration>,
        metrics: Option<Rc<MethodMetrics>>,
    ) -> Result<ClientStream, Status> {
        if let Some(supplier) = &self.metadata {
            with_outgoing_metadata(&mut metadata, supplier)?;
        }
        if self.closed.get() {
            return Err(client_conn_closing());
        }
        let channel = self.channel.as_ref().map_err(Clone::clone)?;
        let mut request = grpc_compio::Request::new(());
        *request.metadata_mut() = grpc_compio::metadata::MetadataMap::from_headers(metadata);
        if let Some(timeout) = timeout {
            request.set_timeout(timeout);
        }
        let cancel = request.cancellation_handle();
        let stream = channel.call(method, request, MAX_GRPC_FRAME_SIZE).await;
        let stream = stream.map_err(Status::from_compio)?;
        Ok(ClientStream::new(stream, cancel, metrics))
    }

    /// Closes the connection, as Go's `Close`: it stops checking the server's
    /// health, and shuts its channel down, which fails the calls on it with
    /// `Canceled`, as it does those that come after.
    pub fn close(&self) {
        if self.closed.replace(true) {
            return;
        }
        drop(self.health.take());
        if let Ok(channel) = &self.channel {
            channel.shutdown();
        }
    }

    /// Checks the server's health once, as Go's `healthClient.Check`.
    async fn check_health(&self) -> Result<EnumValue<ServingStatus>, Status> {
        let request = HealthCheckRequest::default().encode_to_bytes();
        let timeout = Some(self.health_ping_timeout);
        let response = self
            .invoke(HEALTH_CHECK, request, HeaderMap::new(), timeout)
            .await?;
        let response = decode::<HealthCheckResponse>(&response)?;
        Ok(response.status)
    }

    /// Tells the pool that the connection broke, from a task of its own, as
    /// Go's `notifyDisconnect`.
    fn notify_disconnect(&self) {
        let on_failure = Rc::clone(&self.on_failure);
        let target = self.target.clone();
        let notify = async move { on_failure(&target) };
        self.runtime.spawn(notify).detach();
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // The health task may hold the last reference: it ends on its own
        // once it finds the connection gone
        if let Some(health) = self.health.take() {
            health.detach();
        }
        self.close();
    }
}

/// grpc-compio's endpoint of `authority`, with `tls` if any, and grpc-go's
/// settings of Oxia's clients, with h2's windows: their keep-alive PINGs go on
/// while idle, with no limit on those without data, as grpc-go's. It fails on
/// a server name that TLS refuses.
fn endpoint(
    authority: &Authority,
    tls: Option<&ClientTlsConfig>,
) -> Result<Endpoint, grpc_compio::transport::Error> {
    let scheme = if tls.is_some() { "https" } else { "http" };
    // A scheme and an authority are a URI that grpc-compio takes
    let mut endpoint = Endpoint::from_shared(format!("{scheme}://{authority}"))
        .expect("checked: a scheme and a host:port authority");
    if let Some(tls) = tls {
        let config = grpc_compio::transport::ClientTlsConfig::from_rustls(Arc::clone(&tls.config))
            .domain_name(tls.server_name.clone());
        endpoint = endpoint.tls_config(config)?;
    }
    tcp::dial_with_go_keepalive(proxy::connect_as_go(endpoint))
        .http2_keep_alive_interval(DEFAULT_GRPC_CLIENT_KEEP_ALIVE_TIME)
        .keep_alive_timeout(DEFAULT_GRPC_CLIENT_KEEP_ALIVE_TIMEOUT)
        .keep_alive_while_idle(true)
        .http2_max_pings_without_data(None)
        .connect_timeout(MIN_CONNECT_TIMEOUT)
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535)
        .http2_max_header_list_size(MAX_HEADER_LIST_SIZE)
        .http2_soft_max_header_list_size(MAX_HEADER_LIST_SIZE)
        .user_agent(USER_AGENT_VALUE)
}

/// Checks the server's health every `interval`, as Go's `healthCheckLoop`,
/// until the connection closes, the server doesn't implement the checks, or
/// the checks break the connection.
async fn health_check_loop(runtime: Runtime, connection: Weak<Connection>, interval: Duration) {
    let mut consecutive_failures = 0;
    loop {
        runtime.sleep(interval).await;
        let Some(connection) = connection.upgrade() else {
            return;
        };
        let checked = connection.check_health().await;
        let target = &connection.target;
        let should_disconnect = match checked {
            Err(status) if status.code() == Code::Unimplemented => {
                tracing::debug!(%target, "Connection health ping is unsupported");
                return;
            }
            Ok(status) if status == ServingStatus::SERVING => {
                consecutive_failures = 0;
                false
            }
            Ok(status) => {
                tracing::warn!(%target, ?status, "Connection health ping returned unhealthy status");
                true
            }
            Err(error) => {
                consecutive_failures += 1;
                tracing::warn!(
                    %target,
                    consecutive_failures,
                    %error,
                    "Connection health ping failed"
                );
                consecutive_failures >= CONNECTION_HEALTH_FAILURE_THRESHOLD
            }
        };
        if should_disconnect && !connection.disconnected.replace(true) {
            connection.notify_disconnect();
            return;
        }
    }
}

/// The status of a call on a connection that is closed, as grpc-go's
/// `ErrClientConnClosing`.
fn client_conn_closing() -> Status {
    Status::new(Code::Canceled, "grpc: the client connection is closing")
}

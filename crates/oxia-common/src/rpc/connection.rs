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

//! A connection of a client to a server of gRPC, as Go's
//! `common/rpc/connection.go`, with the client's side of gRPC over HTTP/2,
//! which grpc-go's `ClientConn` gives the Go code, on h2 used directly (D44).
//!
//! A connection dials its target when a call first needs it, over TCP or TLS, and
//! again when the call after its HTTP/2 connection broke needs it, as
//! grpc-go's `ClientConn` does. It pings the server as grpc-go's keep-alive,
//! with Oxia's settings, and checks the health of the server, as Go's
//! connection does, every 10 s: once the server says that it doesn't serve,
//! or after 3 checks in a row that fail, it tells its pool, which closes it.
//!
//! A call fails with grpc-go's codes, at the points where grpc-go fails it: a
//! connection that can't be dialed or that breaks fails its calls with
//! `Unavailable`, a deadline that passes with `DeadlineExceeded`, and a
//! response that isn't gRPC's with the code of its HTTP status (D46).
//!
//! Not ported yet: the authentication of the calls.

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::marker::PhantomData;
use std::pin::{Pin, pin};
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::task::{Context, Poll, Waker, ready};
use std::time::Duration;
use std::{fmt, io, str};

use buffa::{EnumValue, Message};
use bytes::Bytes;
use compio::net::TcpStream;
use compio_tls::TlsConnector;
use grpc_compio::client::GrpcService;
use h2::client::{ResponseFuture, SendRequest};
use h2::{Ping, PingPong, Reason, RecvStream, SendStream};
use http::header::{CONTENT_TYPE, TE, USER_AGENT};
use http::uri::Authority;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, Uri};
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse};
use oxia_runtime::{Instant, JoinHandle, Runtime};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::constant::MAX_GRPC_FRAME_SIZE;
use crate::rpc::grpc::{
    Chunk, Code, GRPC_MESSAGE, GRPC_STATUS, GRPC_STATUS_DETAILS_BIN, MessageDeframer, Status,
    code_of, content_subtype, decode_details, decode_message, encode_timeout, is_valid_bin_value,
};
use crate::rpc::grpcmetrics::{self, MethodMetrics, RpcType};
use crate::rpc::metadata::{MetadataValueSupplier, with_outgoing_metadata};
use crate::rpc::tcp::{self, TcpIo, TlsIo};
use crate::security::ClientTlsConfig;

#[cfg(test)]
pub(crate) mod tests;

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

/// What a connection calls, with its target, once it is broken: Go's
/// `connectionFailureCallback`.
pub(crate) type ConnectionFailureCallback = Rc<dyn Fn(&str)>;

/// A connection to the server of a target, as Go's `connection`, on which
/// calls go: grpc-go's `ClientConn`, with the checks of the server's health.
///
/// It stays on the core that made it.
pub struct Connection {
    runtime: Runtime,
    target: String,
    /// The target without its prefix of TLS.
    address: String,
    /// The TLS that the connection dials with, if any.
    tls: Option<ClientTlsConfig>,
    dialer: Rc<dyn Dialer>,
    authority: Authority,
    metadata: Option<MetadataValueSupplier>,
    on_failure: ConnectionFailureCallback,
    /// The channel of grpc-compio that the calls go on instead, when the
    /// dialer gives an endpoint of it: TCP's, without TLS.
    channel: Option<grpc_compio::client::Channel>,
    health_ping_timeout: Duration,
    /// The HTTP/2 connection that the calls go on, which a call dials when
    /// there is none, or when it broke.
    transport: RefCell<Transport>,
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
    /// [`ClientTlsConfig::system`]; else without TLS. `dialer` connects it to the
    /// server: [`TcpDialer`] in production.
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
        dialer: Rc<dyn Dialer>,
    ) -> Result<Rc<Connection>, Status> {
        Connection::with_health_config(
            runtime,
            target,
            tls,
            metadata,
            on_failure,
            dialer,
            DEFAULT_CONNECTION_HEALTH_INTERVAL,
            DEFAULT_CONNECTION_HEALTH_PING_TIMEOUT,
        )
    }

    /// As [`new`](Self::new), with the cadence and the deadline of the checks
    /// of the server's health, as Go's `newConnectionWithHealthConfig`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_health_config(
        runtime: &Runtime,
        target: &str,
        tls: Option<ClientTlsConfig>,
        metadata: Option<MetadataValueSupplier>,
        on_failure: ConnectionFailureCallback,
        dialer: Rc<dyn Dialer>,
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
        let channel = dialer
            .grpc_compio_endpoint(address, tls.as_ref())
            .map(|endpoint| endpoint.connect_lazy());
        let connection = Rc::new(Connection {
            runtime: runtime.clone(),
            channel,
            target: target.to_owned(),
            address: address.to_owned(),
            tls,
            dialer,
            authority,
            metadata,
            on_failure,
            health_ping_timeout,
            transport: RefCell::new(Transport::Idle),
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
        self: &Rc<Self>,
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
        self: &Rc<Self>,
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
        self: &Rc<Self>,
        method: &str,
        mut metadata: HeaderMap,
        timeout: Option<Duration>,
        metrics: Option<Rc<MethodMetrics>>,
    ) -> Result<ClientStream, Status> {
        let deadline = timeout.map(|timeout| self.runtime.now() + timeout);
        if let Some(supplier) = &self.metadata {
            with_outgoing_metadata(&mut metadata, supplier)?;
        }
        if let Some(channel) = &self.channel {
            if self.closed.get() {
                return Err(client_conn_closing());
            }
            let mut request = grpc_compio::Request::new(());
            *request.metadata_mut() = grpc_compio::metadata::MetadataMap::from_headers(metadata);
            if let Some(timeout) = timeout {
                request.set_timeout(timeout);
            }
            let cancel = RefCell::new(Some(request.cancellation_handle()));
            let stream = channel.call(method, request, MAX_GRPC_FRAME_SIZE).await;
            let stream = stream.map_err(Status::from_compio)?;
            return Ok(ClientStream {
                inner: StreamInner::Compio(Box::new(CompioStream {
                    stream,
                    cancel,
                    failed: RefCell::default(),
                    metrics,
                })),
            });
        }
        let uri = Uri::builder()
            .scheme(if self.tls.is_some() { "https" } else { "http" })
            .authority(self.authority.clone())
            .path_and_query(method)
            .build()
            .map_err(|_| {
                Status::new(Code::Internal, format!("malformed method name {method:?}"))
            })?;
        let opened = async {
            let http2 = self.transport().await?;
            let stream = http2.open(&self.runtime, uri, metadata, deadline, metrics);
            Ok(ClientStream {
                inner: StreamInner::H2(Box::new(stream.await?)),
            })
        };
        match deadline {
            Some(deadline) => {
                let timeout = deadline - self.runtime.now();
                let opened = self.runtime.timeout(timeout, opened).await;
                opened.unwrap_or_else(|_| Err(deadline_exceeded()))
            }
            None => opened.await,
        }
    }

    /// Closes the connection, as Go's `Close`: it stops checking the server's
    /// health, and closes its HTTP/2 connection, which fails the calls on it
    /// with `Canceled`, as it does those that come after.
    pub fn close(&self) {
        if self.closed.replace(true) {
            return;
        }
        drop(self.health.take());
        if let Transport::Ready(http2) = self.transport.replace(Transport::Idle) {
            http2.close();
        }
        if let Some(channel) = &self.channel {
            channel.shutdown();
        }
    }

    /// The HTTP/2 connection to the server, dialed if there is none, or if it
    /// broke: once for all the calls that wait for it.
    async fn transport(self: &Rc<Self>) -> Result<Rc<Http2>, Status> {
        let dial = {
            if self.closed.get() {
                return Err(client_conn_closing());
            }
            let mut transport = self.transport.borrow_mut();
            match &*transport {
                Transport::Ready(http2) if !http2.ended.get() => return Ok(Rc::clone(http2)),
                Transport::Connecting(dial) => Rc::clone(dial),
                _ => {
                    let dial = Rc::new(Dial::default());
                    *transport = Transport::Connecting(Rc::clone(&dial));
                    let dialing = dial_task(
                        self.runtime.clone(),
                        Rc::clone(&self.dialer),
                        self.address.clone(),
                        self.tls.clone(),
                        Rc::downgrade(self),
                        Rc::clone(&dial),
                    );
                    self.runtime.spawn(dialing).detach();
                    dial
                }
            }
        };
        let http2 = poll_fn(|cx| dial.poll_result(cx)).await?;
        if self.closed.get() {
            http2.close();
            return Err(client_conn_closing());
        }
        Ok(http2)
    }

    /// Checks the server's health once, as Go's `healthClient.Check`.
    async fn check_health(self: &Rc<Self>) -> Result<EnumValue<ServingStatus>, Status> {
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

/// The HTTP/2 connection of a [`Connection`].
enum Transport {
    /// None: the next call dials one.
    Idle,
    /// Being dialed, for the calls that wait for it.
    Connecting(Rc<Dial>),
    /// Dialed: the calls go on it until it ends.
    Ready(Rc<Http2>),
}

/// A dial, whose result the calls that wait for it share.
#[derive(Default)]
struct Dial {
    result: RefCell<Option<Result<Rc<Http2>, Status>>>,
    waiters: RefCell<Vec<Waker>>,
}

impl Dial {
    fn poll_result(&self, cx: &mut Context<'_>) -> Poll<Result<Rc<Http2>, Status>> {
        if let Some(result) = &*self.result.borrow() {
            return Poll::Ready(result.clone());
        }
        let mut waiters = self.waiters.borrow_mut();
        if !waiters.iter().any(|waker| waker.will_wake(cx.waker())) {
            waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }

    fn complete(&self, result: Result<Rc<Http2>, Status>) {
        *self.result.borrow_mut() = Some(result);
        for waker in self.waiters.take() {
            waker.wake();
        }
    }
}

/// Dials `address` of `connection` with `dialer`, with `tls` if any, for the
/// calls that wait for `dial`, and makes the result the connection's
/// transport, unless it has moved on.
async fn dial_task(
    runtime: Runtime,
    dialer: Rc<dyn Dialer>,
    address: String,
    tls: Option<ClientTlsConfig>,
    connection: Weak<Connection>,
    dial: Rc<Dial>,
) {
    let connected = connect(&runtime, &*dialer, &address, tls);
    let dialed = runtime.timeout(MIN_CONNECT_TIMEOUT, connected);
    let result = dialed.await.unwrap_or_else(|_| {
        let error = format!("dial tcp {address}: i/o timeout");
        Err(dial_error(&error))
    });
    let result = result.map(Rc::new);
    if let Some(connection) = connection.upgrade() {
        let mut transport = connection.transport.borrow_mut();
        if matches!(&*transport, Transport::Connecting(own) if Rc::ptr_eq(own, &dial)) {
            *transport = match &result {
                Ok(http2) => Transport::Ready(Rc::clone(http2)),
                Err(_) => Transport::Idle,
            };
        }
    }
    dial.complete(result);
}

/// Dials `address` with `dialer`, and starts HTTP/2 on what it connected.
async fn connect(
    runtime: &Runtime,
    dialer: &dyn Dialer,
    address: &str,
    tls: Option<ClientTlsConfig>,
) -> Result<Http2, Status> {
    let io = dialer.dial(address, tls).await?;
    handshake(runtime, io).await
}

/// What a [`Connection`] reads and writes the bytes of HTTP/2 through.
pub trait Io: AsyncRead + AsyncWrite + Unpin {}

impl<I: AsyncRead + AsyncWrite + Unpin> Io for I {}

/// What a dial of a [`Dialer`] returns: the IO of the connection to the server,
/// or the status that the calls waiting for it fail with.
pub type Dialed = Pin<Box<dyn Future<Output = Result<Box<dyn Io>, Status>>>>;

/// How a [`Connection`] reaches its server, as grpc-go's `WithContextDialer`:
/// [`TcpDialer`] in production, and connections in memory in a simulation.
pub trait Dialer {
    /// Connects to `address`, `host:port`, with `tls` if any. A dial that fails
    /// fails the calls waiting for it with the status it returns, and one that
    /// takes longer than 20 s with `Unavailable`, as grpc-go does.
    fn dial(&self, address: &str, tls: Option<ClientTlsConfig>) -> Dialed;

    /// The endpoint of grpc-compio that reaches `address`, with `tls` if any, for the
    /// calls to go through grpc-compio instead of this dialer: None, by
    /// default, as only TCP's dialer has one.
    fn grpc_compio_endpoint(
        &self,
        address: &str,
        tls: Option<&ClientTlsConfig>,
    ) -> Option<grpc_compio::client::Endpoint> {
        let _ = (address, tls);
        None
    }
}

/// The dialer of grpc-go: TCP, with the options of Go's sockets, then TLS when
/// given, which fails a server that doesn't choose HTTP/2 with ALPN.
#[derive(Clone, Copy, Debug, Default)]
pub struct TcpDialer;

impl Dialer for TcpDialer {
    fn dial(&self, address: &str, tls: Option<ClientTlsConfig>) -> Dialed {
        Box::pin(dial_tcp(address.to_owned(), tls))
    }

    fn grpc_compio_endpoint(
        &self,
        address: &str,
        tls: Option<&ClientTlsConfig>,
    ) -> Option<grpc_compio::client::Endpoint> {
        let scheme = if tls.is_some() { "https" } else { "http" };
        let endpoint = grpc_compio::client::Endpoint::from_shared(format!("{scheme}://{address}"));
        let mut endpoint = endpoint.ok()?;
        if let Some(tls) = tls {
            let config =
                grpc_compio::transport::ClientTlsConfig::from_rustls(Arc::clone(&tls.config))
                    .domain_name(tls.server_name.clone());
            endpoint = endpoint.tls_config(config).ok()?;
        }
        // grpc-go's settings of Oxia's clients, and h2's windows
        endpoint
            .http2_keep_alive_interval(DEFAULT_GRPC_CLIENT_KEEP_ALIVE_TIME)
            .keep_alive_timeout(DEFAULT_GRPC_CLIENT_KEEP_ALIVE_TIMEOUT)
            .keep_alive_while_idle(true)
            .connect_timeout(MIN_CONNECT_TIMEOUT)
            .tcp_keepalive(Some(tcp::go_keepalive()))
            .initial_stream_window_size(65_535)
            .initial_connection_window_size(65_535)
            .user_agent(USER_AGENT_VALUE)
            .ok()
    }
}

async fn dial_tcp(address: String, tls: Option<ClientTlsConfig>) -> Result<Box<dyn Io>, Status> {
    let stream = TcpStream::connect(&address).await.map_err(|error| {
        let error = format!("dial tcp {address}: {error}");
        dial_error(&error)
    })?;
    tcp::set_options(&stream);
    let Some(tls) = tls else {
        return Ok(Box::new(TcpIo::new(stream)));
    };
    let connector = TlsConnector::from(tls.config);
    let stream = connector
        .connect(&tls.server_name, stream)
        .await
        .map_err(|error| handshake_error(&error.to_string()))?;
    if stream.negotiated_alpn().as_deref() != Some(b"h2") {
        let error = "credentials: cannot check peer: missing selected ALPN property";
        return Err(handshake_error(error));
    }
    Ok(Box::new(TlsIo::new(stream)))
}

/// Starts HTTP/2 on `io`, as a client, with a task that drives it until it
/// ends.
async fn handshake<I>(runtime: &Runtime, io: I) -> Result<Http2, Status>
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let last_read = Rc::new(Cell::new(runtime.now()));
    let io = ClientIo {
        io,
        runtime: runtime.clone(),
        last_read: Rc::clone(&last_read),
    };
    let handshaken = h2::client::Builder::new().handshake::<_, Chunk>(io).await;
    let (send_request, connection) =
        handshaken.map_err(|error| dial_error(&format!("http2 handshake: {error}")))?;
    let ended = Rc::new(Cell::new(false));
    let driven = drive(
        runtime.clone(),
        connection,
        last_read,
        Ended(Rc::clone(&ended)),
    );
    let driver = runtime.spawn(driven);
    Ok(Http2 {
        send_request,
        ended,
        closing: Cell::new(false),
        driver: RefCell::new(Some(driver)),
    })
}

/// An HTTP/2 connection to the server, and the task that drives it.
struct Http2 {
    send_request: SendRequest<Chunk>,
    /// Whether the connection has ended: the next call dials another.
    ended: Rc<Cell<bool>>,
    /// Whether its [`Connection`] closed it.
    closing: Cell<bool>,
    driver: RefCell<Option<JoinHandle<()>>>,
}

impl Http2 {
    /// Opens a stream of a call to `uri`, with `metadata`, once the server
    /// takes another stream.
    async fn open(
        self: Rc<Self>,
        runtime: &Runtime,
        uri: Uri,
        metadata: HeaderMap,
        deadline: Option<Instant>,
        metrics: Option<Rc<MethodMetrics>>,
    ) -> Result<H2Stream, Status> {
        let head = request_head(uri, metadata, deadline.map(|d| d - runtime.now()));
        let sent = async {
            let mut send_request = self.send_request.clone().ready().await?;
            send_request.send_request(head, false)
        };
        let (response, send) = sent.await.map_err(|error| self.status_of(&error, false))?;
        Ok(H2Stream::new(
            runtime, self, deadline, response, send, metrics,
        ))
    }

    /// Closes the connection: the calls on it fail.
    fn close(&self) {
        self.closing.set(true);
        drop(self.driver.take());
    }

    /// The status of a call that h2 failed with `error`, as grpc-go gives it.
    /// `expired` tells whether the call's deadline has passed, when the server
    /// cancelled it.
    fn status_of(&self, error: &h2::Error, expired: bool) -> Status {
        if self.closing.get() {
            return client_conn_closing();
        }
        match error.reason() {
            Some(reason) if error.is_reset() && error.is_remote() => {
                let code = match reason_code(reason) {
                    Code::Canceled if expired => Code::DeadlineExceeded,
                    code => code,
                };
                let message =
                    format!("stream terminated by RST_STREAM with error code: {reason:?}");
                Status::new(code, message)
            }
            _ if error.is_io() || error.is_go_away() => Status::new(
                Code::Unavailable,
                format!("connection error: desc = \"transport: {error}\""),
            ),
            _ => Status::new(Code::Internal, error.to_string()),
        }
    }
}

/// Sets the flag that says that a connection ended once its task ends, or is
/// dropped.
struct Ended(Rc<Cell<bool>>);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

/// Drives the HTTP/2 `connection` until it ends, or its keep-alive fails.
async fn drive<I>(
    runtime: Runtime,
    mut connection: h2::client::Connection<ClientIo<I>, Chunk>,
    last_read: Rc<Cell<Instant>>,
    _ended: Ended,
) where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let mut ping_pong = connection.ping_pong().expect("taken once");
    let mut keepalive = pin!(keepalive(&runtime, &mut ping_pong, &last_read));
    let mut connection = pin!(connection);
    let failed = poll_fn(|cx| {
        if let Poll::Ready(ended) = connection.as_mut().poll(cx) {
            return Poll::Ready(ended.err().map(|error| error.to_string()));
        }
        keepalive
            .as_mut()
            .poll(cx)
            .map(|()| Some("keepalive ping failed to receive ACK within timeout".to_owned()))
    })
    .await;
    if let Some(error) = failed {
        tracing::debug!(%error, "Connection failed");
    }
}

/// Pings the server as grpc-go's keep-alive does: once nothing has been read
/// for [`DEFAULT_GRPC_CLIENT_KEEP_ALIVE_TIME`], whether or not calls are open.
/// It returns when nothing has been read for
/// [`DEFAULT_GRPC_CLIENT_KEEP_ALIVE_TIMEOUT`] after a ping, the
/// acknowledgement included, and the connection fails.
async fn keepalive(runtime: &Runtime, ping_pong: &mut PingPong, last_read: &Cell<Instant>) {
    loop {
        let idle_until = last_read.get() + DEFAULT_GRPC_CLIENT_KEEP_ALIVE_TIME;
        if runtime.now() < idle_until {
            runtime.sleep_until(idle_until).await;
            continue;
        }
        // Fails only once the connection is gone, whose driver then ends
        let _ = ping_pong.send_ping(Ping::opaque());
        let sent = runtime.now();
        loop {
            let quiet_until = last_read.get().max(sent) + DEFAULT_GRPC_CLIENT_KEEP_ALIVE_TIMEOUT;
            if runtime.now() >= quiet_until {
                return;
            }
            let mut expiry = pin!(runtime.sleep_until(quiet_until));
            let ponged = poll_fn(|cx| match ping_pong.poll_pong(cx) {
                Poll::Ready(_) => Poll::Ready(true),
                Poll::Pending => expiry.as_mut().poll(cx).map(|()| false),
            });
            if ponged.await {
                break;
            }
        }
    }
}

/// The IO of an HTTP/2 connection, which notes when it last read, for the
/// keep-alive.
struct ClientIo<I> {
    io: I,
    runtime: Runtime,
    last_read: Rc<Cell<Instant>>,
}

impl<I: AsyncRead + Unpin> AsyncRead for ClientIo<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        ready!(Pin::new(&mut self.io).poll_read(cx, buf))?;
        if buf.filled().len() > before {
            self.last_read.set(self.runtime.now());
        }
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for ClientIo<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// The headers of the request of a call to `uri`, as grpc-go writes them,
/// with `metadata`, and the time left to the call, if any.
fn request_head(uri: Uri, metadata: HeaderMap, timeout: Option<Duration>) -> Request<()> {
    let mut head = Request::new(());
    *head.method_mut() = Method::POST;
    *head.uri_mut() = uri;
    *head.headers_mut() = metadata;
    let headers = head.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
    headers.insert(TE, HeaderValue::from_static("trailers"));
    headers.insert(USER_AGENT, HeaderValue::from_static(USER_AGENT_VALUE));
    if let Some(timeout) = timeout {
        let timeout =
            HeaderValue::try_from(encode_timeout(timeout)).expect("checked: digits and a unit");
        headers.insert(GRPC_TIMEOUT, timeout);
    }
    head
}

const GRPC_TIMEOUT: HeaderName = HeaderName::from_static("grpc-timeout");

const USER_AGENT_VALUE: &str = concat!("grpc-rust-oxia/", env!("CARGO_PKG_VERSION"));

/// A stream of a call, as grpc-go's `ClientStream`: the messages of its
/// request, which [`send_msg`](Self::send_msg) sends, and those of its
/// response, which [`recv_msg`](Self::recv_msg) takes, with the status that
/// it ends with.
///
/// One task may send while another receives, through an `Rc`. The deadline
/// of the call fails both with `DeadlineExceeded`. Dropped before its call has
/// ended, it resets the call with `CANCEL`, as the cancel of grpc-go's context
/// does.
pub struct ClientStream {
    inner: StreamInner,
}

enum StreamInner {
    /// On h2, through a [`Dialer`] of the connection's own.
    H2(Box<H2Stream>),
    /// Through grpc-compio, over TCP.
    Compio(Box<CompioStream>),
}

/// A [`ClientStream`] through grpc-compio.
struct CompioStream {
    stream: grpc_compio::client::ClientStream,
    /// Resets the call, once, when Oxia fails it: on a message that doesn't
    /// decode.
    cancel: RefCell<Option<grpc_compio::CancellationHandle>>,
    /// The status that Oxia failed the call with, which every later send and
    /// receive returns, as grpc-go's `finish`.
    failed: RefCell<Option<Status>>,
    /// The counters of the method, but for a unary call, which
    /// [`Connection::invoke`] counts.
    metrics: Option<Rc<MethodMetrics>>,
}

impl CompioStream {
    fn failed(&self) -> Result<(), Status> {
        self.failed.borrow().clone().map_or(Ok(()), Err)
    }
}

impl fmt::Debug for ClientStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.inner {
            StreamInner::H2(stream) => stream.fmt(f),
            StreamInner::Compio(compio) => f
                .debug_struct("ClientStream")
                .field("deadline", &compio.stream.deadline())
                .finish_non_exhaustive(),
        }
    }
}

impl ClientStream {
    /// Sends `message`, once there is room for it, as grpc-go's `SendMsg`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, once it has ended, which may be
    /// `Ok` when the server ended it first, where grpc-go returns `io.EOF`;
    /// `Internal` after [`close_send`](Self::close_send); and
    /// `ResourceExhausted` for a message over
    /// [`MAX_SEND_MESSAGE_LEN`](crate::rpc::grpc::MAX_SEND_MESSAGE_LEN).
    pub async fn send_msg(&self, message: Bytes) -> Result<(), Status> {
        match &self.inner {
            StreamInner::H2(stream) => stream.send_msg(message).await,
            StreamInner::Compio(compio) => {
                compio.failed()?;
                let sent = compio.stream.send_message(message).await;
                sent.map_err(Status::from_compio)?;
                if let Some(metrics) = &compio.metrics {
                    metrics.sent();
                }
                Ok(())
            }
        }
    }

    /// Ends the request, as grpc-go's `CloseSend`. It does nothing once the
    /// request or the call has ended.
    pub fn close_send(&self) {
        match &self.inner {
            StreamInner::H2(stream) => stream.close_send(),
            StreamInner::Compio(compio) => compio.stream.close_send(),
        }
    }

    /// The next message of the response, or None once the call has ended
    /// with `Ok`, as grpc-go's `RecvMsg`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, when it isn't `Ok`: the server's,
    /// or that of a failure, such as `Unavailable` for a connection that
    /// broke.
    pub async fn recv_msg(&self) -> Result<Option<Bytes>, Status> {
        match &self.inner {
            StreamInner::H2(stream) => stream.recv_msg().await,
            StreamInner::Compio(compio) => {
                compio.failed()?;
                let received = compio.stream.message().await;
                let received = received.map_err(Status::from_compio);
                if let Some(metrics) = &compio.metrics {
                    match &received {
                        Ok(Some(_)) => metrics.received(),
                        Ok(None) => metrics.handled_with(Code::Ok),
                        Err(status) => metrics.handled_with(status.code()),
                    }
                }
                received
            }
        }
    }

    /// Ends the call with `status`, unless it ended before, and returns the
    /// status it ends with: it resets the call with `CANCEL`, as grpc-go's
    /// `finish`.
    fn fail(&self, status: Status) -> Status {
        match &self.inner {
            StreamInner::H2(stream) => stream
                .state
                .borrow_mut()
                .finish(status, Some(Reason::CANCEL)),
            StreamInner::Compio(compio) => {
                let failed = compio.failed.borrow_mut().get_or_insert(status).clone();
                if let Some(cancel) = compio.cancel.take() {
                    cancel.cancel();
                }
                failed
            }
        }
    }

    /// The single message of the response, after which the call ends with
    /// `Ok`, as grpc-go's unary calls and `CloseAndRecv` take it.
    async fn recv_single(&self) -> Result<Bytes, Status> {
        match &self.inner {
            StreamInner::H2(stream) => stream.recv_single().await,
            StreamInner::Compio(_) => {
                let Some(message) = self.recv_msg().await? else {
                    let message = "cardinality violation: received no response message from \
                                   non-server-streaming RPC";
                    return Err(Status::new(Code::Internal, message));
                };
                match self.recv_msg().await? {
                    None => Ok(message),
                    Some(_) => {
                        let message = "cardinality violation: expected <EOF> for non \
                                       server-streaming RPCs, but received another message";
                        Err(Status::new(Code::Internal, message))
                    }
                }
            }
        }
    }
}

/// A [`ClientStream`] on h2.
///
/// One task may send while another receives, through an `Rc`. The deadline
/// of the call fails both with `DeadlineExceeded`, and resets the call with
/// `CANCEL`, as grpc-go does. Dropped before its call has ended, it resets the
/// call with `CANCEL`, as the cancel of grpc-go's context does.
struct H2Stream {
    runtime: Runtime,
    http2: Rc<Http2>,
    deadline: Option<Instant>,
    state: RefCell<StreamState>,
    /// The counters of the method, but for a unary call, which
    /// [`Connection::invoke`] counts.
    metrics: Option<Rc<MethodMetrics>>,
}

impl fmt::Debug for H2Stream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientStream")
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl H2Stream {
    fn new(
        runtime: &Runtime,
        http2: Rc<Http2>,
        deadline: Option<Instant>,
        response: ResponseFuture,
        send: SendStream<Chunk>,
        metrics: Option<Rc<MethodMetrics>>,
    ) -> Self {
        H2Stream {
            runtime: runtime.clone(),
            http2,
            deadline,
            metrics,
            state: RefCell::new(StreamState {
                send,
                send_closed: false,
                response: ResponseState::Head(response),
                body_ended: false,
                deframer: MessageDeframer::new(MAX_GRPC_FRAME_SIZE),
                held: 0,
                status: None,
                sender: None,
                receiver: None,
            }),
        }
    }

    /// Sends `message`, once h2 has room for it, as grpc-go's `SendMsg`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, once it has ended, which may be
    /// `Ok` when the server ended it first, where grpc-go returns `io.EOF`;
    /// `Internal` after [`close_send`](Self::close_send); and
    /// `ResourceExhausted` for a message over
    /// [`MAX_SEND_MESSAGE_LEN`](crate::rpc::grpc::MAX_SEND_MESSAGE_LEN).
    async fn send_msg(&self, message: Bytes) -> Result<(), Status> {
        let mut chunk = Some(Chunk::new(message)?);
        let sent = self
            .with_deadline(|state, cx| state.poll_send(cx, &mut chunk, &self.http2))
            .await;
        if let (Ok(()), Some(metrics)) = (&sent, &self.metrics) {
            metrics.sent();
        }
        sent
    }

    /// Ends the request, as grpc-go's `CloseSend`. It does nothing once the
    /// request or the call has ended.
    fn close_send(&self) {
        let mut state = self.state.borrow_mut();
        if !state.send_closed && state.status.is_none() {
            // Fails only when the stream is closed, and then nothing goes out
            let _ = state.send.send_data(Chunk::end(), true);
        }
        state.send_closed = true;
    }

    /// The next message of the response, or None once the call has ended
    /// with `Ok`, as grpc-go's `RecvMsg`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, when it isn't `Ok`: the server's,
    /// or that of a failure, as grpc-go gives it, such as `Unavailable` for a
    /// connection that broke, or `Internal` for a response that ends in the
    /// middle of a message, or without trailers.
    async fn recv_msg(&self) -> Result<Option<Bytes>, Status> {
        let received = self
            .with_deadline(|state, cx| state.poll_recv(cx, &self.http2, self.expired()))
            .await;
        if let Some(metrics) = &self.metrics {
            match &received {
                Ok(Some(_)) => metrics.received(),
                Ok(None) => metrics.handled_with(Code::Ok),
                Err(status) => metrics.handled_with(status.code()),
            }
        }
        received
    }

    /// The single message of the response, after which the call ends with
    /// `Ok`, as grpc-go's unary calls and `CloseAndRecv` take it.
    async fn recv_single(&self) -> Result<Bytes, Status> {
        let Some(message) = self.recv_msg().await? else {
            let message = "cardinality violation: received no response message from \
                           non-server-streaming RPC";
            return Err(Status::new(Code::Internal, message));
        };
        match self.recv_msg().await? {
            None => Ok(message),
            Some(_) => {
                let message = "cardinality violation: expected <EOF> for non server-streaming \
                               RPCs, but received another message";
                let status = Status::new(Code::Internal, message);
                Err(self.state.borrow_mut().finish(status, Some(Reason::CANCEL)))
            }
        }
    }

    /// Polls `poll` until it is ready, or until the deadline of the call
    /// passes, which ends the call.
    async fn with_deadline<T>(
        &self,
        mut poll: impl FnMut(&mut StreamState, &mut Context<'_>) -> Poll<Result<T, Status>>,
    ) -> Result<T, Status> {
        let mut expiry = pin!(
            self.deadline
                .map(|deadline| self.runtime.sleep_until(deadline))
        );
        poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            if let Poll::Ready(result) = poll(&mut state, cx) {
                return Poll::Ready(result);
            }
            match expiry.as_mut().as_pin_mut().map(|expiry| expiry.poll(cx)) {
                Some(Poll::Ready(())) => {
                    let status = state.finish(deadline_exceeded(), Some(Reason::CANCEL));
                    Poll::Ready(Err(status))
                }
                _ => Poll::Pending,
            }
        })
        .await
    }

    fn expired(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| deadline <= self.runtime.now())
    }
}

impl Drop for H2Stream {
    fn drop(&mut self) {
        let state = self.state.get_mut();
        if state.status.is_none() {
            state.send.send_reset(Reason::CANCEL);
        }
    }
}

/// The state of a stream, which its sending and its receiving share, each
/// borrowing it only within a poll.
struct StreamState {
    send: SendStream<Chunk>,
    /// Whether the request has ended.
    send_closed: bool,
    /// The response, until its headers arrive, then its body.
    response: ResponseState,
    /// Whether the messages of the response have all arrived.
    body_ended: bool,
    deframer: MessageDeframer,
    /// The bytes read from the response whose window h2 holds still.
    held: usize,
    /// The status that the call ended with, once it has.
    status: Option<Status>,
    /// The task that sends, while it waits.
    sender: Option<Waker>,
    /// The task that receives, while it waits.
    receiver: Option<Waker>,
}

/// How far the response of a stream has come.
enum ResponseState {
    /// Its headers haven't arrived.
    Head(ResponseFuture),
    /// Its headers have arrived.
    Body(RecvStream),
}

impl StreamState {
    /// Hands the message in `chunk` to h2, once h2 has room for it.
    fn poll_send(
        &mut self,
        cx: &mut Context<'_>,
        chunk: &mut Option<Chunk>,
        http2: &Http2,
    ) -> Poll<Result<(), Status>> {
        if self.status.is_none() && self.send_closed {
            let message = "SendMsg called after CloseSend";
            return Poll::Ready(Err(Status::new(Code::Internal, message)));
        }
        if self.status.is_none()
            && let Some(pending) = chunk.take()
        {
            self.send.reserve_capacity(bytes::Buf::remaining(&pending));
            if self.send.capacity() == 0 {
                match self.send.poll_capacity(cx) {
                    // poll_capacity reads the capacity as capacity() does: it
                    // is ready only with none, once the stream is closed
                    Poll::Ready(Some(Ok(_))) | Poll::Pending => {
                        *chunk = Some(pending);
                        self.sender = Some(cx.waker().clone());
                        return Poll::Pending;
                    }
                    Poll::Ready(Some(Err(_)) | None) => {}
                }
            } else {
                // h2 reclaims the room of a stream that closes: room means an
                // open stream, and a message fits in one send, which
                // MAX_SEND_MESSAGE_LEN bounds
                self.send
                    .send_data(pending, false)
                    .expect("checked: the stream is open, and the message fits");
                return Poll::Ready(Ok(()));
            }
        }
        // The stream is closed: the response tells why
        loop {
            if let Some(status) = &self.status {
                return Poll::Ready(Err(status.clone()));
            }
            self.sender = Some(cx.waker().clone());
            ready!(self.poll_response(cx, http2, false));
        }
    }

    /// The next message of the response, or the end of the call.
    fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
        http2: &Http2,
        expired: bool,
    ) -> Poll<Result<Option<Bytes>, Status>> {
        loop {
            match self.deframer.take_message() {
                Ok(Some(message)) => {
                    self.release(false);
                    return Poll::Ready(Ok(Some(message)));
                }
                Ok(None) => {}
                Err(status) => return Poll::Ready(Err(self.finish(status, Some(Reason::CANCEL)))),
            }
            if let Some(status) = &self.status {
                return Poll::Ready(match status.code() {
                    Code::Ok if self.deframer.buffered() > 0 => {
                        Err(Status::new(Code::Internal, "unexpected EOF"))
                    }
                    Code::Ok => Ok(None),
                    _ => Err(status.clone()),
                });
            }
            if self.poll_response(cx, http2, expired).is_pending() {
                self.release(true);
                self.receiver = Some(cx.waker().clone());
                return Poll::Pending;
            }
        }
    }

    /// Reads what has arrived of the response, whose call hasn't ended: its
    /// headers, a frame of its messages, or its trailers. Ready once it has
    /// read one.
    fn poll_response(&mut self, cx: &mut Context<'_>, http2: &Http2, expired: bool) -> Poll<()> {
        let failed = |error: &h2::Error| http2.status_of(error, expired);
        match &mut self.response {
            ResponseState::Head(response) => match ready!(Pin::new(response).poll(cx)) {
                Ok(response) => self.on_head(response),
                Err(error) => {
                    self.finish(failed(&error), None);
                }
            },
            ResponseState::Body(body) if !self.body_ended => match ready!(body.poll_data(cx)) {
                Some(Ok(data)) => {
                    self.held += data.len();
                    self.deframer.push(data);
                    self.receiver.take().into_iter().for_each(Waker::wake);
                }
                Some(Err(error)) => {
                    self.finish(failed(&error), None);
                }
                None => self.body_ended = true,
            },
            ResponseState::Body(body) => {
                // Once its messages have ended, h2 has the whole response: it has
                // trailers, or none, and reading them doesn't fail
                let status = match ready!(body.poll_trailers(cx)).ok().flatten() {
                    Some(trailers) => trailer_status(&trailers),
                    None => Status::new(
                        Code::Internal,
                        "server closed the stream without sending trailers",
                    ),
                };
                let reset = (!self.send_closed).then_some(Reason::NO_ERROR);
                self.finish(status, reset);
            }
        }
        Poll::Ready(())
    }

    /// Takes the headers of the response, as grpc-go's `operateHeaders`.
    fn on_head(&mut self, response: Response<RecvStream>) {
        let (head, body) = response.into_parts();
        if let Err(status) = check_head(head.status, &head.headers) {
            self.finish(status, Some(Reason::PROTOCOL_ERROR));
        } else if body.is_end_stream() {
            let reset = (!self.send_closed).then_some(Reason::NO_ERROR);
            self.finish(trailer_status(&head.headers), reset);
        } else {
            self.response = ResponseState::Body(body);
        }
    }

    /// Ends the call with `status`, unless it has ended, and returns the
    /// status that it ended with. `reset` resets the stream.
    fn finish(&mut self, status: Status, reset: Option<Reason>) -> Status {
        if self.status.is_none() {
            if let Some(reason) = reset {
                self.send.send_reset(reason);
            }
            self.status = Some(status);
            for waker in [self.sender.take(), self.receiver.take()]
                .into_iter()
                .flatten()
            {
                waker.wake();
            }
        }
        self.status.clone().expect("set")
    }

    /// Gives h2 back the window of the bytes that the caller has taken, and,
    /// while it `waits`, of those of the message that it waits for.
    fn release(&mut self, waits: bool) {
        let ResponseState::Body(body) = &mut self.response else {
            return;
        };
        let buffered = self.deframer.buffered();
        let keep = match (waits, self.deframer.next_len()) {
            (false, _) => buffered,
            (true, Some(len)) => buffered.saturating_sub(len),
            (true, None) => 0,
        };
        if self.held > keep {
            // Fails only once the stream is closed, which needs no window
            let _ = body.flow_control().release_capacity(self.held - keep);
            self.held = keep;
        }
    }
}

/// Checks the headers of a response, as grpc-go's `operateHeaders` does
/// before it takes them: a response that isn't gRPC's fails with the code of
/// its HTTP status, and a binary header that isn't base64 with `Internal`.
fn check_head(http_status: StatusCode, headers: &HeaderMap) -> Result<(), Status> {
    let content_type = headers.get(CONTENT_TYPE);
    let is_grpc = content_type.is_some_and(|value| content_subtype(value.as_bytes()).is_some());
    if !is_grpc {
        let code = match http_status.as_u16() {
            400 => Code::Internal,
            401 => Code::Unauthenticated,
            403 => Code::PermissionDenied,
            404 => Code::Unimplemented,
            429 | 502..=504 => Code::Unavailable,
            _ => Code::Unknown,
        };
        let content_type_error = match content_type {
            Some(value) => format!("transport: received unexpected content-type {value:?}"),
            None => "malformed header: missing HTTP content-type".to_owned(),
        };
        let message = format!(
            "unexpected HTTP status code received from server: {} ({}); {content_type_error}",
            http_status.as_u16(),
            http_status.canonical_reason().unwrap_or_default(),
        );
        return Err(Status::new(code, message));
    }
    check_bin_headers(headers)
}

/// Fails with `Internal` when a binary header isn't base64, as grpc-go does.
fn check_bin_headers(headers: &HeaderMap) -> Result<(), Status> {
    let bad_bin = headers.iter().find(|(name, value)| {
        name.as_str().ends_with("-bin") && !is_valid_bin_value(value.as_bytes())
    });
    match bad_bin {
        Some((name, _)) => Err(Status::new(
            Code::Internal,
            format!("transport: malformed {name}: illegal base64 data"),
        )),
        None => Ok(()),
    }
}

/// The status in the trailers of a call, as grpc-go reads it: `Unknown` when
/// they carry no `grpc-status`, or one that isn't a number.
fn trailer_status(trailers: &HeaderMap) -> Status {
    if let Err(status) = check_bin_headers(trailers) {
        return status;
    }
    let message = trailers
        .get(GRPC_MESSAGE)
        .map(|value| decode_message(value.as_bytes()))
        .unwrap_or_default();
    let code = match trailers.get(GRPC_STATUS) {
        None => Code::Unknown,
        Some(value) => {
            let number = str::from_utf8(value.as_bytes()).ok();
            match number.and_then(|number| number.parse::<i32>().ok()) {
                Some(number) => code_of(number as u32),
                None => {
                    let message = format!("transport: malformed grpc-status: {value:?}");
                    return Status::new(Code::Unknown, message);
                }
            }
        }
    };
    let details: Vec<&[u8]> = trailers
        .get_all(GRPC_STATUS_DETAILS_BIN)
        .iter()
        .map(HeaderValue::as_bytes)
        .collect();
    decode_details(code, message, &details)
}

/// The code of a call that the server reset with `reason`, as grpc-go's
/// `http2ErrConvTab` gives it.
fn reason_code(reason: Reason) -> Code {
    match reason {
        Reason::FLOW_CONTROL_ERROR | Reason::ENHANCE_YOUR_CALM => Code::ResourceExhausted,
        Reason::REFUSED_STREAM => Code::Unavailable,
        Reason::CANCEL => Code::Canceled,
        Reason::INADEQUATE_SECURITY => Code::PermissionDenied,
        Reason::NO_ERROR
        | Reason::PROTOCOL_ERROR
        | Reason::INTERNAL_ERROR
        | Reason::SETTINGS_TIMEOUT
        | Reason::STREAM_CLOSED
        | Reason::FRAME_SIZE_ERROR
        | Reason::COMPRESSION_ERROR
        | Reason::CONNECT_ERROR
        | Reason::HTTP_1_1_REQUIRED => Code::Internal,
        _ => Code::Unknown,
    }
}

/// A stream of typed messages, as grpc-go's `GenericClientStream`: each
/// request message is encoded before it goes, and each response message
/// decoded once it has arrived.
pub struct GenericClientStream<Req, Res> {
    stream: ClientStream,
    messages: PhantomData<fn(&Req) -> Res>,
}

impl<Req, Res> fmt::Debug for GenericClientStream<Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.stream.fmt(f)
    }
}

impl<Req: Message, Res: Message> GenericClientStream<Req, Res> {
    /// The typed messages of `stream`.
    #[must_use]
    pub fn new(stream: ClientStream) -> Self {
        GenericClientStream {
            stream,
            messages: PhantomData,
        }
    }

    /// Sends `request`, as grpc-go's `Send`.
    ///
    /// # Errors
    ///
    /// As [`ClientStream::send_msg`].
    pub async fn send(&self, request: &Req) -> Result<(), Status> {
        self.stream.send_msg(request.encode_to_bytes()).await
    }

    /// The next message of the response, or None once the call has ended with
    /// `Ok`, as grpc-go's `Recv`.
    ///
    /// # Errors
    ///
    /// As [`ClientStream::recv_msg`], and `Internal` for a message that
    /// doesn't decode, which ends the call.
    pub async fn recv(&self) -> Result<Option<Res>, Status> {
        match self.stream.recv_msg().await? {
            Some(message) => self.decode(&message).map(Some),
            None => Ok(None),
        }
    }

    /// Ends the request, as grpc-go's `CloseSend`.
    pub fn close_send(&self) {
        self.stream.close_send();
    }

    /// Ends the request, and returns the single message of the response, as
    /// grpc-go's `CloseAndRecv`.
    ///
    /// # Errors
    ///
    /// As [`recv`](Self::recv), and `Internal` when the server answers with no
    /// message or more than one.
    pub async fn close_and_recv(&self) -> Result<Res, Status> {
        self.stream.close_send();
        let message = self.stream.recv_single().await?;
        self.decode(&message)
    }

    fn decode(&self, message: &[u8]) -> Result<Res, Status> {
        decode(message).map_err(|status| self.stream.fail(status))
    }
}

/// The message in `bytes`, or `Internal`, as grpc-go fails a message that
/// doesn't decode.
fn decode<M: Message>(bytes: &[u8]) -> Result<M, Status> {
    M::decode_from_slice(bytes).map_err(|error| {
        let message = format!("grpc: failed to unmarshal the received message: {error}");
        Status::new(Code::Internal, message)
    })
}

/// The status of a dial that failed, as grpc-go gives it.
fn dial_error(error: &str) -> Status {
    let message = format!("connection error: desc = \"transport: Error while dialing: {error}\"");
    Status::new(Code::Unavailable, message)
}

/// The status of a dial whose handshake of TLS failed, as grpc-go gives it.
fn handshake_error(error: &str) -> Status {
    let message =
        format!("connection error: desc = \"transport: authentication handshake failed: {error}\"");
    Status::new(Code::Unavailable, message)
}

/// The status of a call whose deadline passed, as grpc-go's.
fn deadline_exceeded() -> Status {
    Status::new(Code::DeadlineExceeded, "context deadline exceeded")
}

/// The status of a call on a connection that is closed, as grpc-go's
/// `ErrClientConnClosing`.
fn client_conn_closing() -> Status {
    Status::new(Code::Canceled, "grpc: the client connection is closing")
}

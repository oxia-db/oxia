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

//! The clients of the servers' ports, as Go's `common/rpc`: grpc-compio's
//! channels, with the settings of grpc-go's and of Oxia's clients.
//!
//! A call fails with grpc-go's codes, at the points where grpc-go fails it
//! (D46): `Unavailable` for a connection that can't be dialed or that breaks,
//! `DeadlineExceeded` for a deadline that passes, and the code of its HTTP
//! status for a response that isn't gRPC's.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::Request;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::metadata::MetadataMap;
use http::uri::Authority;
use http::{HeaderMap, HeaderName, HeaderValue};
use oxia_error::{Code, Status};
use oxia_http::tcp;
use oxia_metrics::grpc::{self, MethodMetrics, RpcType};
use oxia_tls::ClientTlsConfig;

use crate::grpc::{MAX_GRPC_FRAME_SIZE, MAX_HEADER_LIST_SIZE};
use crate::proxy;

#[cfg(test)]
#[path = "test/client.rs"]
pub(crate) mod tests;

/// The prefix of a target that is dialed with TLS: Go's `AddressSchemaTLS`.
const ADDRESS_SCHEMA_TLS: &str = "tls://";

/// How long a connection waits without reading anything before it pings the
/// server: Go's `defaultGrpcClientKeepAliveTime`.
const KEEP_ALIVE_TIME: Duration = Duration::from_secs(10);

/// How long a connection waits for anything to read after a ping, before it
/// fails: Go's `defaultGrpcClientKeepAliveTimeout`.
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(3);

/// The longest that a dial takes before it fails: grpc-go's
/// `minConnectTimeout`.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// The wait before a dial again after one that failed. A pool's channel dials
/// on its own, so gRPC's backoff, from 1 s to 120 s, would leave a server that
/// comes back after an outage out of reach for up to two minutes, where Go's
/// pool drops a connection that is dead, and dials at the next call.
const REDIAL_DELAY: Duration = Duration::from_millis(100);

/// The longest wait before a dial again: it bounds how long a server that is
/// back stays out of reach.
const MAX_REDIAL_DELAY: Duration = Duration::from_secs(1);

/// How many times longer each wait is than the one before, as gRPC's.
const REDIAL_MULTIPLIER: f64 = 1.6;

const USER_AGENT: &str = concat!("grpc-rust-oxia/", env!("CARGO_PKG_VERSION"));

/// Gives the headers that a pool adds to each of its calls: it is asked again
/// for each, so that a value that changes, such as the id of the instance of a
/// server once a cluster binds it, goes out as it is then.
pub type HeadersOf = Rc<dyn Fn() -> Vec<(&'static str, String)>>;

/// The channels of a core to the servers that it calls, one for each target,
/// as Go's `ClientPool`.
///
/// A channel dials its target when a call first needs it, and again on its own
/// once its connection breaks, after waits of a second or so at most. It also
/// watches the health of the server, where Go's pool asks every 10 s. Its calls
/// fail with `Unavailable` until the server is back, and while it says that it
/// doesn't serve. A server without the health service counts as healthy. The
/// watch carries none of the pool's headers and no token, so a port that
/// requires a token refuses it, and with it the calls.
///
/// Dropped, the pool closes, as with [`close`](Self::close).
pub struct ClientPool {
    /// Ordered by target, and not hashed: shutting them down wakes their tasks
    /// in this order, which a simulation must replay.
    channels: RefCell<BTreeMap<String, Channel>>,
    tls: Option<ClientTlsConfig>,
    headers: Option<HeadersOf>,
}

impl fmt::Debug for ClientPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientPool")
            .field("channels", &self.channels.borrow().len())
            .finish_non_exhaustive()
    }
}

impl ClientPool {
    /// A pool whose channels dial with `tls`, if any, and whose calls carry the
    /// headers of `headers`, if any.
    #[must_use]
    pub fn new(tls: Option<ClientTlsConfig>, headers: Option<HeadersOf>) -> Self {
        ClientPool {
            channels: RefCell::default(),
            tls,
            headers,
        }
    }

    /// The client of `target`: `host:port`, or `tls://host:port` for the
    /// system's TLS without one of the pool's own.
    ///
    /// # Errors
    ///
    /// As [`build_endpoint`].
    pub fn connect(&self, target: &str) -> Result<Client, Status> {
        let mut channels = self.channels.borrow_mut();
        let channel = match channels.get(target) {
            Some(channel) => channel.clone(),
            None => {
                let endpoint = build_endpoint(target, self.tls.clone())?;
                // Only the channels with a list of addresses check the health
                let channel = Channel::balance_list([endpoint.health_check_service("")]);
                channels.insert(target.to_owned(), channel.clone());
                channel
            }
        };
        Ok(Client {
            channel,
            headers: self.headers.clone(),
        })
    }

    /// Shuts the channels down: the calls of their clients end with
    /// `Cancelled`, as do those that come after.
    pub fn close(&self) {
        for channel in self.channels.take().into_values() {
            channel.shutdown();
        }
    }
}

impl Drop for ClientPool {
    fn drop(&mut self) {
        self.close();
    }
}

/// The client of a server, whose messages are those of the wire.
#[derive(Clone)]
pub struct Client {
    channel: Channel,
    headers: Option<HeadersOf>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

impl Client {
    /// The client of `channel`, whose calls carry no headers of their own.
    #[must_use]
    pub fn new(channel: Channel) -> Self {
        Client {
            channel,
            headers: None,
        }
    }

    /// Opens a call of `method`, `/<service>/<method>`, with `headers`, which
    /// fails with `DeadlineExceeded` if it hasn't completed within `timeout`.
    ///
    /// Its metrics count it as a call of `rpc_type`, as Go's interceptor of the
    /// streams does: its messages, and how it ends, once a receive gives its
    /// end.
    ///
    /// # Errors
    ///
    /// `Unavailable` when the server can't be dialed or doesn't serve,
    /// `Cancelled` once the pool has closed, `DeadlineExceeded` when the timeout
    /// passes first, and `Internal` for a header that HTTP/2 can't carry.
    pub async fn open(
        &self,
        method: &str,
        rpc_type: RpcType,
        headers: HeaderMap,
        timeout: Option<Duration>,
    ) -> Result<ClientStream, Status> {
        let metrics = grpc::method_metrics(true, rpc_type, method);
        metrics.started();
        match self.open_stream(method, headers, timeout).await {
            Ok(stream) => Ok(ClientStream {
                stream,
                metrics: Some(metrics),
            }),
            Err(status) => {
                metrics.handled_with(status.code());
                Err(status)
            }
        }
    }

    /// Calls the unary `method` with `request`, as [`open`](Self::open), and
    /// returns the response.
    ///
    /// # Errors
    ///
    /// The status that the call ends with, and `Internal` when the server
    /// answers with no message or more than one.
    pub async fn invoke(
        &self,
        method: &str,
        request: Bytes,
        headers: HeaderMap,
        timeout: Option<Duration>,
    ) -> Result<Bytes, Status> {
        let metrics = grpc::method_metrics(true, RpcType::Unary, method);
        metrics.started();
        metrics.sent();
        let response = async {
            let stream = self.open_stream(method, headers, timeout).await?;
            // The call is counted here, as a whole
            let stream = ClientStream {
                stream,
                metrics: None,
            };
            stream.send_last_message(request).await?;
            stream.single().await
        };
        let response = response.await;
        if response.is_ok() {
            metrics.received();
        }
        metrics.handled_with(response.as_ref().map_or_else(Status::code, |_| Code::Ok));
        response
    }

    async fn open_stream(
        &self,
        method: &str,
        mut headers: HeaderMap,
        timeout: Option<Duration>,
    ) -> Result<grpc_compio::client::ClientStream, Status> {
        for (name, value) in self.headers.iter().flat_map(|headers| headers()) {
            let value = HeaderValue::try_from(value)
                .map_err(|_| Status::new(Code::Internal, format!("malformed metadata {name:?}")))?;
            headers.insert(HeaderName::from_static(name), value);
        }
        let mut request = Request::new(());
        *request.metadata_mut() = MetadataMap::from_headers(headers);
        if let Some(timeout) = timeout {
            request.set_timeout(timeout);
        }
        let opened = self.channel.call(method, request, MAX_GRPC_FRAME_SIZE);
        opened.await
    }
}

/// The messages of a call. One task may send while another receives. Dropped
/// before the call has ended, it cancels the call.
#[derive(Debug)]
pub struct ClientStream {
    stream: grpc_compio::client::ClientStream,
    /// The counters of the method, but for a call that [`Client::invoke`]
    /// counts.
    metrics: Option<Rc<MethodMetrics>>,
}

impl ClientStream {
    /// Sends `message`, once there is room for it.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, once it has ended, which may be
    /// `Ok` when the server ended it first; and `Internal` once the request
    /// has ended.
    pub async fn send_message(&self, message: Bytes) -> Result<(), Status> {
        self.stream.send_message(message).await?;
        if let Some(metrics) = &self.metrics {
            metrics.sent();
        }
        Ok(())
    }

    /// Sends `message`, and ends the request.
    ///
    /// # Errors
    ///
    /// As [`send_message`](Self::send_message).
    pub async fn send_last_message(&self, message: Bytes) -> Result<(), Status> {
        self.send_message(message).await?;
        self.close_send();
        Ok(())
    }

    /// Ends the request. It does nothing once the request or the call has
    /// ended.
    pub fn close_send(&self) {
        self.stream.close_send();
    }

    /// The next message of the response, or None once the call has ended with
    /// `Ok`.
    ///
    /// # Errors
    ///
    /// The status that the call ended with, when it isn't `Ok`.
    pub async fn message(&self) -> Result<Option<Bytes>, Status> {
        let received = self.stream.message().await;
        if let Some(metrics) = &self.metrics {
            match &received {
                Ok(Some(_)) => metrics.received(),
                Ok(None) => metrics.handled_with(Code::Ok),
                Err(status) => metrics.handled_with(status.code()),
            }
        }
        received
    }

    /// The one message of the response, whose call ends then.
    ///
    /// # Errors
    ///
    /// The status that the call ends with, and `Internal` when the server
    /// answers with no message or more than one.
    pub async fn single(&self) -> Result<Bytes, Status> {
        let violation =
            |what| Status::new(Code::Internal, format!("cardinality violation: {what}"));
        let message = self.message().await?;
        let message = message.ok_or_else(|| violation("received no response message"))?;
        match self.message().await? {
            None => Ok(message),
            Some(_) => Err(violation("received more than one response message")),
        }
    }
}

/// grpc-compio's endpoint of `target`, `host:port`, or `tls://host:port`, with
/// `tls` if any, and the settings of Oxia's clients: their keep-alive pings go
/// on while idle, with no limit on those without data, as grpc-go's.
///
/// # Errors
///
/// `InvalidArgument` for a target that isn't `host:port`, and `Unavailable`
/// for a server name that TLS refuses, as grpc-go's handshake fails the calls.
pub fn build_endpoint(target: &str, tls: Option<ClientTlsConfig>) -> Result<Endpoint, Status> {
    let (address, tls) = match target.strip_prefix(ADDRESS_SCHEMA_TLS) {
        Some(address) => (address, Some(tls.unwrap_or_else(ClientTlsConfig::system))),
        None => (target, tls),
    };
    let authority = address.parse::<Authority>().ok();
    let authority = authority
        .filter(|authority| authority.port().is_some() && !authority.as_str().contains('@'));
    let Some(authority) = authority else {
        let message = format!("error connecting to {target}: not a host:port");
        return Err(Status::new(Code::InvalidArgument, message));
    };
    let scheme = if tls.is_some() { "https" } else { "http" };
    // A scheme and an authority are a URI that grpc-compio takes
    let mut endpoint = Endpoint::from_shared(format!("{scheme}://{authority}"))
        .expect("checked: a scheme and a host:port authority");
    if let Some(tls) = tls {
        let mut server_name = tls.server_name;
        if server_name.is_empty() {
            let host = authority.host();
            server_name = host
                .trim_start_matches('[')
                .trim_end_matches(']')
                .to_owned();
        }
        let config = grpc_compio::transport::ClientTlsConfig::from_rustls(Arc::clone(&tls.config));
        endpoint = endpoint
            .tls_config(config.domain_name(server_name))
            .map_err(|error| {
                let message = format!(
                    "connection error: desc = \"transport: authentication handshake failed: \
                     {error}\""
                );
                Status::new(Code::Unavailable, message)
            })?;
    }
    let endpoint = tcp::dial_with_go_keepalive(proxy::connect_as_go(endpoint))
        .http2_keep_alive_interval(KEEP_ALIVE_TIME)
        .keep_alive_timeout(KEEP_ALIVE_TIMEOUT)
        .keep_alive_while_idle(true)
        .http2_max_pings_without_data(None)
        .connect_timeout(CONNECT_TIMEOUT)
        .connect_backoff(REDIAL_DELAY, REDIAL_MULTIPLIER, MAX_REDIAL_DELAY)
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535)
        .http2_max_header_list_size(MAX_HEADER_LIST_SIZE)
        .http2_soft_max_header_list_size(MAX_HEADER_LIST_SIZE)
        .user_agent(USER_AGENT)
        .expect("checked: a header takes the user agent");
    Ok(endpoint)
}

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

//! The gRPC servers of the slots, grpc-compio's, with the settings of Oxia's.
//!
//! The Go server leaves gRPC to grpc-go 1.85, and grpc-compio does what
//! grpc-go does where a client can tell: it checks the head of a request in
//! grpc-go's order, refuses it with the same HTTP status and code (D46), and
//! answers with the same headers. A read or a send of a message that fails
//! ends the call at once with its status, whatever the service returns after,
//! and a deadline that passes resets the call with `CANCEL`.

use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use compio_tls::rustls::ServerConfig;
use grpc_compio::server::{HandlerPanics, Server};
use grpc_compio::service::InterceptorLayer;
use grpc_compio::transport::ServerTlsConfig;
use oxia_auth::{AuthenticationProvider, GrpcAuthenticationDelegator};
use oxia_metrics::grpc::GoMetrics;
use oxia_rpc::grpc::{
    MAX_HEADER_LIST_SIZE, TCP_KEEPALIVE_IDLE, TCP_KEEPALIVE_INTERVAL, TCP_KEEPALIVE_RETRIES,
};

/// How long a client has to start HTTP/2 on a new connection, before the
/// server closes it: grpc-go's `connectionTimeout`.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);

/// The most often that a client may ping the server: Go's
/// `defaultGrpcServerKeepAliveMinTime`. Oxia's clients ping every 10 s; a
/// client that pings more often is sent GOAWAY `too_many_pings`.
const KEEP_ALIVE_MIN_TIME: Duration = Duration::from_secs(5);

/// Whether a client may ping with no call open: Go's
/// `defaultGrpcServerKeepPermitWithoutStream`. Oxia's clients ping while idle.
const KEEP_ALIVE_PERMIT_WITHOUT_STREAM: bool = true;

/// A server with Go's settings, which has no service yet, and nothing to
/// listen on.
///
/// With `tls`, a connection starts TLS before HTTP/2. With `authentication`,
/// the token of each call is checked before the call is routed or read, as
/// Go's interceptors do before its handler: a call that the provider refuses
/// ends with `Unauthenticated`.
#[must_use]
pub fn build_server(
    tls: Option<Arc<ServerConfig>>,
    authentication: Option<Rc<dyn AuthenticationProvider>>,
) -> Server {
    let server = Server::builder()
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535)
        .handshake_timeout(HANDSHAKE_TIMEOUT)
        // The pings that Go's EnforcementPolicy allows
        .http2_keepalive_min_interval(KEEP_ALIVE_MIN_TIME)
        .http2_keepalive_permit_while_idle(KEEP_ALIVE_PERMIT_WITHOUT_STREAM)
        .http2_max_header_list_size(MAX_HEADER_LIST_SIZE)
        .http2_soft_max_header_list_size(MAX_HEADER_LIST_SIZE)
        // A panic stops the slot, as that of any of its tasks does: the
        // shards of the call may be half-updated
        .handler_panics(HandlerPanics::Propagate)
        .tcp_keepalive(TCP_KEEPALIVE_IDLE)
        .tcp_keepalive_interval(TCP_KEEPALIVE_INTERVAL)
        .tcp_keepalive_retries(TCP_KEEPALIVE_RETRIES)
        .observer(GoMetrics::Server);
    let mut server = match authentication {
        Some(provider) => {
            let delegator = GrpcAuthenticationDelegator::new(provider);
            server.authenticate(InterceptorLayer::new(delegator))
        }
        None => server,
    };
    if let Some(tls) = tls {
        let tls = ServerTlsConfig::from_rustls(tls);
        server = server
            .tls_config(tls)
            .expect("a rustls configuration of its own is a valid one");
    }
    server
}

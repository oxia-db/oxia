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

//! TCP keep-alive as Go's sockets have it, for the servers and the clients of
//! gRPC: a probe after 15 s without traffic, then every 15 s, until 9 go
//! unanswered and the connection fails.

use std::time::Duration;

/// The time without traffic before Go's sockets send the first TCP keep-alive
/// probe.
pub const KEEPALIVE_IDLE: Duration = Duration::from_secs(15);

/// The time between Go's TCP keep-alive probes.
pub const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);

/// The TCP keep-alive probes that go unanswered before Go's sockets fail the
/// connection.
pub const KEEPALIVE_RETRIES: u32 = 9;

/// `endpoint`, whose connections grpc-compio dials with Go's TCP keep-alive.
pub fn dial_with_go_keepalive(
    endpoint: grpc_compio::client::Endpoint,
) -> grpc_compio::client::Endpoint {
    endpoint
        .tcp_keepalive(KEEPALIVE_IDLE)
        .tcp_keepalive_interval(KEEPALIVE_INTERVAL)
        .tcp_keepalive_retries(KEEPALIVE_RETRIES)
}

/// `server`, whose connections grpc-compio accepts with Go's TCP
/// keep-alive.
pub fn accept_with_go_keepalive(
    server: grpc_compio::server::Server,
) -> grpc_compio::server::Server {
    server
        .tcp_keepalive(KEEPALIVE_IDLE)
        .tcp_keepalive_interval(KEEPALIVE_INTERVAL)
        .tcp_keepalive_retries(KEEPALIVE_RETRIES)
}

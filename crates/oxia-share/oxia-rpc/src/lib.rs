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

//! gRPC, for the clients and the servers, as `common/rpc` and
//! `oxiad/common/rpc` are in Go.
//!
//! Only the authority of a request, the check of the instance id of the
//! internal port, the options of the authentication, gRPC's wire format, the
//! server's side of a connection, and the client's, over TCP or TLS, with its
//! unary calls, which grpc-go gives the Go code, the metrics of the calls, and
//! the pool of the clients' connections are ported yet.

pub mod authority;
pub mod client_pool;
pub mod connection;
pub mod grpc;
pub mod grpc_server;
pub mod grpcmetrics;
pub mod instance_id;
pub mod metadata;
mod proxy;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use
)]
#[cfg_attr(not(test), allow(clippy::all, clippy::pedantic))]
pub mod test_client;

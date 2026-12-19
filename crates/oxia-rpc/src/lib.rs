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

//! gRPC over HTTP/2 on compio, both sides, as `common/rpc` is in Go: the
//! connections and the pool of the clients, the server, with TLS,
//! authentication and keep-alive, their metadata and their metrics.

pub mod client_pool;
pub mod connection;
pub mod grpc_server;
pub mod grpcmetrics;
mod head;
mod listener;
pub mod metadata;

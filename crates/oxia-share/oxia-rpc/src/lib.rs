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

//! The gRPC clients of Oxia, as `common/rpc` is in Go: over TCP or TLS, with
//! their pool, the limits of gRPC's messages and metadata that both sides keep,
//! and the [`authority`] and the [`headers`] that a call names. Of the servers, only what a port is
//! made from is here ([`server`]): each component has its own.

pub mod authority;
pub mod client;
pub mod error;
pub mod grpc;
pub mod headers;
mod proxy;
pub mod server;

#[cfg(any(test, feature = "test-util"))]
#[path = "test/lib.rs"]
pub mod tests;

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

//! The messages of gRPC's interop tests, `grpc.testing`, and the tests that
//! run its cases (github.com/grpc/grpc, `doc/interop-test-descriptions.md`)
//! between Oxia's gRPC layer and grpc-go: grpc-go's client against the Rust
//! server, and the Rust client against grpc-go's server, over TCP and TLS.
//!
//! The Go side is `grpcinterop`, a module of its own beside this crate, which
//! the tests build with the `go` of the `PATH`.

#[allow(missing_docs)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/protos.rs"));
}

pub use generated::*;

#[cfg(test)]
mod tests;

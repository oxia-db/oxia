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
//! `common/rpc/connection.go`: grpc-compio's `Channel`, which does what
//! grpc-go's `ClientConn` does, with the checks of the server's health.
//!
//! The channel dials its target when a call first needs it, over TCP or TLS,
//! and again after its connection broke. It pings the server as grpc-go's
//! keep-alive, with Oxia's settings. The connection checks the health of the
//! server, as Go's does, every 10 s: once the server says that it doesn't
//! serve, or after 3 checks in a row that fail, it tells its pool, which
//! closes it.
//!
//! A call fails with grpc-go's codes, at the points where grpc-go fails it
//! (D46): grpc-compio fails a connection that can't be dialed or that breaks
//! with `Unavailable`, a deadline that passes with `DeadlineExceeded`, and a
//! response that isn't gRPC's with the code of its HTTP status.
//!
//! Not ported yet: the authentication of the calls.

mod client_stream;
mod connection;
#[cfg(test)]
#[path = "../test/connection/mod.rs"]
pub(crate) mod tests;

pub use self::client_stream::{ClientStream, GenericClientStream};
pub(crate) use self::connection::ConnectionFailureCallback;
pub use self::connection::{ADDRESS_SCHEMA_TLS, Connection};

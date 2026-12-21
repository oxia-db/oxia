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

//! HTTP/1.1, as much of Go's `net/http` as Oxia uses beside gRPC: the server
//! of the metrics, which answers `GET` and `HEAD`, and the client that gets
//! the documents of an OIDC issuer. Both run on any connection with the traits
//! of IO of futures, as compio's TCP and compio-tls's streams have them, so
//! that they run on compio and on compio-sim alike.

mod client;
mod connection;
mod error;
mod server;

pub(crate) use client::get;
pub(crate) use connection::Connection;
pub(crate) use error::Error;
pub(crate) use server::{Response, serve_connection};

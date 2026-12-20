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

//! The server of a TCP address, which Go's `grpc_server.go` starts and closes:
//! it accepts connections as grpc-go's `Serve` does, and serves each with
//! [`serve_connection`](super::serve_connection), over TCP or TLS.
//!
//! It binds its address as Go's `net.Listen("tcp", address)` does, so that a
//! configuration binds the same socket in both servers: a wildcard address,
//! such as the default `0.0.0.0`, binds IPv6's, which takes the clients of
//! IPv4 too where the system maps them into IPv6. The connections it accepts
//! have the options of Go's: `TCP_NODELAY`, and TCP keep-alive.
//!
//! Each core of a data server accepts the connections of a port on a socket
//! of its own, with `SO_REUSEPORT` (routing §2): Linux deals the connections
//! out among the sockets, where macOS gives them all to one.

mod accept;
mod bind;
mod closing;
mod server;
#[cfg(test)]
mod tests;

pub use self::accept::Listener;
pub(crate) use self::accept::is_temporary;
pub use self::bind::bind;
pub use self::server::{GrpcServer, StartError};

// What the tests, with `use super::*`, took from this module before its split
#[cfg(test)]
use std::future::{Future, poll_fn};
#[cfg(test)]
use std::io;
#[cfg(test)]
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
#[cfg(test)]
use std::num::NonZeroUsize;
#[cfg(test)]
use std::rc::Rc;
#[cfg(test)]
use std::time::Duration;

#[cfg(test)]
use oxia_runtime::Runtime;
#[cfg(test)]
use socket2::{Domain, Socket, Type};

#[cfg(test)]
use self::bind::{maps_ipv4, preferred, socket_address, split_host_port};
#[cfg(test)]
use self::server::KEEP_ALIVE_MIN_TIME;
#[cfg(test)]
use crate::rpc::auth::AuthenticationProvider;

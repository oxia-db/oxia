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

//! The data server, as Go's `dataserver.Server`: the threads that serve its
//! two ports, which it starts, and closes in Go's order
//! ([architecture](../../../../../docs/rust/2-architecture.md) §2).
//!
//! [`Server::try_new`] opens the `MANIFEST` and binds both ports, with a socket
//! for each data slot, on the thread `oxia-server`, which then starts the slots
//! (`slots`): the data slots, which run the shards and serve
//! the ports, and the control slot. It returns once every slot serves.
//!
//! [`Server::close`] closes the server as Go's `Close` does: each data slot
//! closes its dispatcher, which ends the health checks and the streams of the
//! assignments, and refuses the calls from then on; it closes its shards, which
//! ends their calls; and then the public port, and the internal one, wait for
//! the calls left. The control slot ends the streams of the coordinator
//! meanwhile. A slot that stops before, such as when it panics, stops the
//! server: every slot stops at once, and `close` reports why.
//!
//! A [standalone](crate::standalone) server starts the same way, without the
//! `MANIFEST` and the internal port: the control slot has each data slot lead
//! its shards, before the public port serves. A shard that fails to lead fails
//! the start.

mod error;
mod host;
mod ports;
mod running;
mod server;
mod slot_parts;
mod threads;

pub use self::error::{StartError, ThreadError};
pub use self::host::{Host, HostedServer};
pub use self::server::Server;

#[cfg(test)]
pub(crate) use self::{
    ports::Port,
    running::{Plan, Running},
};

#[cfg(test)]
#[path = "../test/server/mod.rs"]
pub(crate) mod tests;

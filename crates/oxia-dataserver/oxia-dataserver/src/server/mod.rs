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
//! [`Server::start`] starts the control thread, which opens the `MANIFEST`,
//! binds both ports with a socket for each core, and starts each core on a
//! thread of its own. It returns once every core serves. The control thread
//! keeps the table of the shards, and serves what the coordinator asks of the
//! whole server.
//!
//! [`Server::close`] closes the server as Go's `Close` does, in steps that
//! every core takes before the next one starts: each core closes its
//! dispatcher, which ends the health checks and the streams of the
//! assignments; the table closes, and with it the copy of each core, which
//! refuses the calls from then on; each core closes its shards, which ends
//! their calls; and then its public port and its internal one, which wait for
//! the calls left. A core that stops before, such as when it panics, stops the
//! server: the control thread stops every core at once, in the middle of a
//! step or not, and `close` reports why.
//!
//! A [standalone](crate::standalone) server starts the same way, without the
//! `MANIFEST` and the internal port: the table places its shards first, and
//! each core leads those it runs before it serves the public port. A shard
//! that fails to lead closes the server, in the same steps.

mod control;
mod core_parts;
mod core_task;
mod error;
mod host;
mod server;
mod standalone_shards;
mod threads;

pub(crate) use self::core_parts::new_director;
pub use self::error::{StartError, ThreadError};
pub use self::host::{Host, HostedServer};
pub use self::server::Server;
pub(crate) use self::standalone_shards::{StandaloneShard, StandaloneShards};

#[cfg(test)]
#[path = "../test/server/mod.rs"]
pub(crate) mod tests;

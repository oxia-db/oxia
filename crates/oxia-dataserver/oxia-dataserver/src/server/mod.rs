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
//! [`Server::start`] opens the `MANIFEST`, checks both ports, and starts the
//! slots on grpc-compio's `Slots`: the data slots
//! ([`DataSlot`](oxia_dsdp::slots::DataSlot)), which run the shards and serve
//! the ports, and the ctl slot
//! ([`CtlSlot`](oxia_dscp::slots::CtlSlot)).
//!
//! A [standalone](Server::start_standalone) server starts the same way, without the
//! `MANIFEST` and the internal port: the ctl slot has each data slot lead
//! its shards, before the public port serves.

mod bootstrap;
mod error;
mod server;

pub use self::error::{SlotError, StartError};
pub use self::server::Server;
pub use oxia_dscp::slots::StandaloneShards;

#[cfg(test)]
#[path = "../test/server/mod.rs"]
pub(crate) mod tests;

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

//! A data server on grpc-compio's slots
//! ([architecture](../../../../../docs/rust/2-architecture.md) §2): the start
//! and the close of its threads. It takes the place of [`server`](crate::server),
//! and nothing but its tests uses it yet: the public port serves only the
//! health so far.
//!
//! [`Server::start`] opens the `MANIFEST`, checks both ports, and starts two
//! sets of slots, joined by a bridge: the data slots
//! ([`DataSlot`](oxia_dsdp::slots::DataSlot)), which run the shards and serve
//! the ports, and the ctl slot ([`CtlSlot`](oxia_dscp::slots::CtlSlot)).
//! [`Server::close`] closes them in Go's order.
//!
//! A [standalone](Server::start_standalone) server has no `MANIFEST` and no
//! internal port: the ctl slot has the data slots lead its shards, before the
//! public port serves.

mod bootstrap;
mod error;
mod server;

pub use self::error::{SlotError, StartError};
pub use self::server::Server;
pub use oxia_dscp::slots::StandaloneShards;

#[cfg(test)]
#[path = "../test/slots/mod.rs"]
mod tests;

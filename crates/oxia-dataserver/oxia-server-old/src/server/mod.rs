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

//! A data server ([architecture](../../../../../docs/rust/2-architecture.md) §2): what it starts
//! from, a [`ServerConfig`], and its life, from its bootstrap to its close, a [`Server`].
//!
//! It starts two sets of slots, threads of grpc-compio's, joined by a bridge: the data slots
//! ([`DataSlot`](crate::slot::DataSlot)), which run the shards and serve the ports, and
//! the ctl slot ([`CtlSlot`](crate::slot::CtlSlot)). It is then an actor: one task of its own, on
//! the thread that started it, has the slots and the metrics
//! ([`ServerActor`](actor::ServerActor)). Its main loop waits for the context of the server to
//! be cancelled, for a slot to fail, and for the configuration to change, and it alone ends the
//! slots. The [`Server`] is only the handle of that task.

mod actor;
mod config;
mod server;

pub use self::config::{ServerConfig, StandaloneShards};
pub use self::server::Server;

#[cfg(test)]
#[path = "../test/server/mod.rs"]
mod tests;

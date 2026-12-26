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

//! A data server ([architecture](../../../../../docs/rust/2-architecture.md) §2): a [`Server`],
//! which is what it starts from, and then a [`RunningServer`], from its bootstrap to its close.
//!
//! It starts two sets of slots, threads of grpc-compio's, joined by a bridge: the data slots
//! ([`DataSlot`](crate::slot::DataSlot)), which run the shards and serve the ports, and
//! the ctl slot ([`CtlSlot`](crate::slot::CtlSlot)). It has no task of its own: each slot cancels
//! the context of the server as it ends, or as a task of it panics, and whoever started the server
//! waits for that context, and closes it.

mod running;
mod server;
mod standalone;

pub use self::running::RunningServer;
pub use self::server::Server;
pub use self::standalone::StandaloneShards;

#[cfg(test)]
#[path = "../test/server/mod.rs"]
mod tests;

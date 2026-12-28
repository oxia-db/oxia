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

//! The slots of the data server, threads of grpc-compio's: the data slots, which run the shards and
//! serve the ports ([`DataSlot`]), and the ctl slot, which places the shards and changes the whole
//! server ([`CtlSlot`]), with a directory for each. `oxia-server` starts them, and closes them.
//!
//! The data slots start from one [`DataSlotConfig`], and share a [`SharedState`]: they watch the
//! assignments that the ctl slot gives, count their shards that lead, for the ctl slot to read as it
//! assigns a slot, and read the instance that the server is bound to, which the [`Manifest`] sets once.
//! The slots share nothing else.
//!
//! A bridge of grpc-compio passes the messages of the data slots to the ctl slot ([`ToCtl`]), and, as a
//! server that has initial shards starts, those back (`initial`). Another takes the calls for the whole
//! server from the internal port of the data slots to the ctl slot, which serves them.
//!
//! Each slot has the services that it serves, and how a call comes to them. `route` says which slot
//! runs a call; both slots check that it may come in (`admission`), and run its handler, and stream its
//! replies, with [`oxia_stream`].

mod admission;
mod assignments;
mod ctl;
mod data;
pub mod error;
mod initial;
mod route;

use grpc_compio::server::SlotBridge;

pub use self::ctl::{CtlSlot, CtlSlots, Lead, Manifest, ToCtl, read_instance_id};
pub use self::data::{DataSlot, DataSlotConfig, DataSlots, SharedState};
/// What the ports of the data slots are made from.
pub use oxia_rpc::server::GrpcServer;

/// Joins the ctl slot and the data slots of a server, whose shards `D` directs.
pub type Bridge<D> = SlotBridge<CtlSlot<D>, DataSlot<D>>;

#[cfg(test)]
#[path = "test/lib/mod.rs"]
pub(crate) mod tests;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();

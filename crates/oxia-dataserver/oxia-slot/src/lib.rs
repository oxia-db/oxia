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

//! The slots of the data server: the data slots, which run the shards and serve the ports, and the ctl
//! slot, which places the shards and changes the whole server.

#![allow(
    dead_code,
    unused_imports,
    reason = "the slots come in parts, and nothing starts them before the last"
)]

mod admission;
mod assignments;
mod ctl;
mod data;
pub mod error;
mod initial;
mod route;

use grpc_compio::server::SlotBridge;

pub use self::ctl::{CtlSlot, CtlSlots, Lead, Manifest, ToCtl, read_instance_id};
pub use self::data::{DataSlot, DataSlotConfig, SharedState};

/// Joins the ctl slot and the data slots of a server, whose shards `D` directs.
pub type Bridge<D> = SlotBridge<CtlSlot<D>, DataSlot<D>>;

#[cfg(test)]
#[path = "test/lib/mod.rs"]
pub(crate) mod tests;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();

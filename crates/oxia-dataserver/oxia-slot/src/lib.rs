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
//! The data slots start from one [`DataSlotConfig`], and watch the assignments that the ctl slot
//! gives. Each counts its shards that lead, for the ctl slot to read as it assigns a slot. The slots
//! share nothing else. A bridge of grpc-compio passes their messages ([`ToCtl`], `ToData`), each in
//! the directory of the slot that receives it. Another takes the calls for the whole server from the
//! internal port of the data slots to the ctl slot, which serves them.
//!
//! Each slot has the services that it serves, and how a call comes to them. `route` says which slot
//! runs a call; both slots check its instance (`instance`), run what has to end on a task (`run`), stream
//! their replies (`stream`), and make their gRPC servers of `server`.

mod assignments;
mod ctl;
mod data;
pub mod error;
mod instance;
mod route;
mod run;
mod server;
mod stream;

use grpc_compio::server::SlotBridge;

pub use self::ctl::{CtlError, CtlSlot, CtlSlots, Manifest, ToCtl, read_instance_id};
#[cfg(test)]
pub(crate) use self::ctl::{serve_calls, serve_health};
#[cfg(test)]
pub(crate) use self::data::SlotStatus;
pub(crate) use self::data::ToData;
pub use self::data::{DataSlot, DataSlotConfig, DataSlots, GrpcServer};
pub use self::server::build_server;

/// Joins the ctl slot and the data slots of a server, whose shards `D` directs.
pub type Bridge<D> = SlotBridge<CtlSlot<D>, DataSlot<D>>;

#[cfg(test)]
#[path = "test/lib/mod.rs"]
pub(crate) mod tests;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();

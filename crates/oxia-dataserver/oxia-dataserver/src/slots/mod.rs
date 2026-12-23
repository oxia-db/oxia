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
//! The calls that a data server serves on the slot of their shard
//! The slots of a data server ([routing](../../../../../docs/rust/3-routing.md)
//! §6): the control slot ([`CpSlot`]), which knows the slot of each shard and
//! serves what the coordinator asks of the whole server, and the data slots
//! ([`DpSlot`]), which run the shards and serve the two ports.
//!
//! They share nothing: each owns its state, and the two sides tell each other
//! what changes by the messages of [`messages`], over a bridge of grpc-compio.
//! A call for a shard of another slot goes there through grpc-compio, which
//! asks [`placement`] for the slot.

mod controller;
mod cp_slot;
mod dp_slot;
mod messages;
mod placement;
mod route_table;
mod shards;
mod standalone;

pub(crate) use self::cp_slot::{Control, CpSlot};
pub(crate) use self::dp_slot::{Crash, DpParts, DpSlot, InstanceId};

pub(crate) use self::placement::{Placed, route_internal_call, route_public_call};
#[cfg(test)]
pub(crate) use self::shards::Shards;
pub(crate) use self::shards::{Entry, Shard};
#[cfg(test)]
pub(crate) use self::standalone::CloseShared;
pub(crate) use self::standalone::{Lead, StandaloneShards};

#[cfg(test)]
#[path = "../test/slots/mod.rs"]
pub(crate) mod tests;

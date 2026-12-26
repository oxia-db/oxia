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

//! The slots of the server, threads of grpc-compio's: the data
//! slots, which run the shards and serve the ports ([`DataSlot`]), and the ctl slot, which
//! places the shards and changes the whole server ([`CtlSlot`]). The data slots start from one
//! [`SlotConfig`], and watch the assignments that the ctl slot gives. The slots share nothing
//! else: a bridge of grpc-compio passes their messages ([`ToCtl`], [`ToData`]). A data slot tells
//! grpc-compio which one has the shard of a call ([`ShardPlacement`]).

mod assignment;
mod config;
mod ctl;
mod data;
mod messages;
mod placement;
mod standalone;

pub(crate) use self::assignment::ShardAssignmentsDispatcher;
pub(crate) use self::config::{NewRpc, SlotConfig};
pub(crate) use self::ctl::CtlSlot;
pub(crate) use self::data::DataSlot;
#[cfg(test)]
pub(crate) use self::data::SlotStatus;
pub(crate) use self::messages::{ToCtl, ToData};
pub(crate) use self::placement::ShardPlacement;

#[cfg(test)]
#[path = "../test/slot/mod.rs"]
pub(crate) mod tests;

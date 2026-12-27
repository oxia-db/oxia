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

//! The [`DataSlot`]: what it starts from ([`DataSlotConfig`]), how all of them start with the ports
//! ([`DataSlots`]), what it is told ([`ToData`]), and what it serves (`handler`).
//!
//! A call comes through a port in this order (`docs/rust/3-routing.md` §3):
//! - the server of the port, with its TLS, which checks the token of the call (`slots`);
//! - [`route`](crate::route): which slot runs the call, where grpc-compio takes it;
//! - `admission`, on the public port, or [`instance`](crate::instance), on the internal one: whether
//!   the port admits the call there;
//! - `handler`: the service of the call, which runs it on the shard.

pub(crate) mod admission;
mod config;
mod data;
pub(super) mod handler;
mod message;
mod slots;

pub use self::config::DataSlotConfig;
pub use self::data::DataSlot;
#[cfg(test)]
pub(crate) use self::data::SlotStatus;
pub use self::message::ToData;
pub(crate) use self::message::{Lead, Left};
pub use self::slots::{DataSlots, GrpcServer};

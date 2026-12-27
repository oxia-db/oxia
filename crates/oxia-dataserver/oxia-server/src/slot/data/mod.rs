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
//! ([`DataSlots`]), what it is told ([`ToData`]), how a call gets in through its ports (`port`), and
//! the services that run it (`service`), with which of them each port has (`routes`).

mod config;
mod data;
mod initial_shards;
mod message;
mod port;
mod routes;
mod service;
mod slots;

pub(crate) use self::config::DataSlotConfig;
pub(crate) use self::data::DataSlot;
#[cfg(test)]
pub(crate) use self::data::SlotStatus;
pub(crate) use self::message::ToData;
pub(crate) use self::port::GrpcServer;
#[cfg(test)]
pub(crate) use self::port::{AuthorityCheck, CalledAuthority};
#[cfg(test)]
pub(crate) use self::routes::{internal_routes, public_routes};
pub(crate) use self::slots::DataSlots;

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

//! What stands in for the coordinator of a server that has initial shards: the ctl slot places them on
//! the data slots, has each lead its part of them, and gives the assignments (`ctl`); a data slot leads
//! its part, as the one message that it ever gets asks, [`LeadShards`] (`data`); and the public port has
//! the clients call the authority that they called already ([`NoteAuthority`], `authority`).
//!
//! It is temporary: once the coordinator is written in Rust, such a server embeds it, and this
//! directory goes, with [`ToCtl::Lead`](crate::ToCtl::Lead) (`ctl/messages/lead.rs`), the message of the
//! `Mailbox` of [`DataSlot`](crate::DataSlot),
//! [`Assignments::standalone`](crate::assignments::Assignments::standalone), the leader that
//! `GetShardAssignments` names without a coordinator, and the initial shards of `DataServer`.

mod authority;
mod ctl;
mod data;

#[cfg(test)]
pub(crate) use self::authority::CalledAuthority;
pub(crate) use self::authority::{NoteAuthority, leader_of_initial_shards};
pub(crate) use self::ctl::lead_initial_shards;
pub use self::data::LeadShards;
pub(crate) use self::data::handle_lead_shards;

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

//! The services of the two ports, one per file: [`ClientService`] on the public one,
//! [`CoordinationService`] and [`ReplicationService`] on the internal one. A call comes
//! to its service on the slot of its shard, once it is checked ([`route`](crate::route)).
//!
//! The handlers of the clients' calls and of the leaders' are with their services, and
//! those of the coordinator's in the control plane (`oxia_dscp::handler`).

mod client;
mod coordination;
mod replication;

pub(crate) use self::client::ClientService;
pub(crate) use self::coordination::CoordinationService;
pub(crate) use self::replication::ReplicationService;

#[cfg(test)]
#[path = "../test/service/mod.rs"]
mod tests;

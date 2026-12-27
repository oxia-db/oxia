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

//! What a data slot serves, by what comes to it:
//!
//! - the clients' calls for a shard, and for the assignments, on the public port: [`ClientService`];
//! - the coordinator's calls for a shard, on the internal port: [`CoordinationService`];
//! - the calls of the leaders on other servers, on the internal port: [`ReplicationService`];
//! - the messages of the ctl slot, [`ToData`](super::ToData), over the bridge of the slots: `bridge`.
//!
//! A call comes to its service on the slot of its shard, once it is admitted. The calls for the whole
//! server, and the health checks, are the ctl slot's.

mod bridge;
mod client;
mod coordination;
mod replication;

pub(crate) use self::client::ClientService;
pub(crate) use self::coordination::CoordinationService;
pub(crate) use self::replication::ReplicationService;

#[cfg(test)]
#[path = "../../test/data/handler/mod.rs"]
mod tests;

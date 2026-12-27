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

//! The services of the two ports, one per file, with their logic: [`ClientService`] on the
//! public one, [`CoordinationService`] and [`ReplicationService`] on the internal one, and
//! [`HealthService`] on both. A call comes to its service on the slot of its shard, once it
//! is admitted ([`port`](super::port)). The calls for the whole server are the ctl slot's.

mod client;
mod coordination;
mod health;
mod replication;
mod stream;

pub(in crate::slot) use self::client::ClientService;
pub(in crate::slot) use self::coordination::CoordinationService;
pub(in crate::slot) use self::health::HealthService;
pub(in crate::slot) use self::replication::ReplicationService;

#[cfg(test)]
#[path = "../../../test/slot/data/service/mod.rs"]
mod tests;

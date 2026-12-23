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

//! The gRPC services of a data slot, on both ports, and how a call reaches the
//! slot of its shard ([routing](../../../../../docs/rust/3-routing.md) §3).
//!
//! grpc-compio takes a call to the slot of its shard first ([`Placed`]), and
//! generated code calls the method of the service there, which passes the call
//! to its handler, in the data plane (`oxia-dsdp`) or in the control plane
//! (`oxia-dscp`). What each port checks of its calls first is in `checks`.

mod checks;
mod client;
mod coordination;
mod placement;
mod replication;

pub(crate) use self::checks::{AuthorityCheck, InstanceCheck};
pub(crate) use self::client::ClientService;
pub(crate) use self::coordination::CoordinationService;
pub(crate) use self::placement::{Placed, route_call};
pub(crate) use self::replication::ReplicationService;

#[cfg(test)]
#[path = "../test/service/mod.rs"]
mod tests;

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

//! How a call of either port reaches the slot of its shard
//! ([routing](../../../../../docs/rust/3-routing.md) §3), what the port checks
//! of it there, and how its service answers it.
//!
//! grpc-compio takes a call to the slot of its shard first ([`Placed`], with
//! [`route_call`]), where the layer of the port ([`AuthorityCheck`] or
//! [`InstanceCheck`]) checks it before its service gets it. The services
//! ([`ClientService`] on the public port, [`CoordinationService`] and
//! [`ReplicationService`] on the internal one) then run its handler on the
//! shard. The handlers of the clients' calls and of the leaders' are with their
//! services, and those of the coordinator's in the control plane
//! (`oxia_dscp::handler`). [`public_routes`] and [`internal_routes`] are the
//! services of each port.

mod checks;
mod client;
mod coordination;
mod placement;
mod replication;
mod service;

pub(crate) use self::checks::{AuthorityCheck, InstanceCheck};
pub(crate) use self::client::ClientService;
pub(crate) use self::coordination::CoordinationService;
pub(crate) use self::placement::{Placed, route_call};
pub(crate) use self::replication::ReplicationService;
use self::service::change;
pub(crate) use self::service::{internal_routes, public_routes};

#[cfg(test)]
#[path = "../test/service/mod.rs"]
mod tests;

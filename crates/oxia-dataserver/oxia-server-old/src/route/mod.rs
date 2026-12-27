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

//! The route of a call, from the port that takes it to the service on the slot of its
//! shard ([routing](../../../../../docs/rust/3-routing.md) §3).
//!
//! [`public_router`] and [`internal_router`] are the servers of the two ports on a data
//! slot. grpc-compio takes a call to the slot of its shard first ([`Placed`], with
//! [`route_call`]), where the layer of the port ([`AuthorityCheck`] or
//! [`InstanceCheck`]) checks it before its service gets it.
//!
//! [`Placed`]: route::Placed
//! [`route_call`]: route::route_call
//! [`AuthorityCheck`]: checks::AuthorityCheck
//! [`InstanceCheck`]: checks::InstanceCheck

mod checks;
mod route;

pub(crate) use self::checks::{CalledAuthority, refuse_authority};
pub(crate) use self::route::{internal_router, public_router};
#[cfg(test)]
pub(crate) use self::{
    checks::{AuthorityCheck, InstanceCheck},
    route::{Placed, find_method, internal_routes, public_routes, route_call},
};

#[cfg(test)]
#[path = "../test/route/mod.rs"]
pub(crate) mod tests;

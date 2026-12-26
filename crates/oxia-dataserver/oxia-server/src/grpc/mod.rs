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

//! The gRPC servers of the ports, grpc-compio's, with the settings of Oxia's, and the way of a
//! call to its service (`docs/rust/3-routing.md` §3).
//!
//! `public_router` and `internal_router` are the servers of the two ports on a data slot, with
//! their services. grpc-compio takes a call to the slot of its shard first: `route_call` finds
//! the shard, and the `slot` module its slot. There, the layer of the port, `AuthorityCheck` or
//! `InstanceCheck`, checks the call before its service gets it.
//!
//! The Go server leaves gRPC to grpc-go 1.85, and grpc-compio does what
//! grpc-go does where a client can tell: it checks the head of a request in
//! grpc-go's order, refuses it with the same HTTP status and code (D46), and
//! answers with the same headers. A read or a send of a message that fails
//! ends the call at once with its status, whatever the service returns after,
//! and a deadline that passes resets the call with `CANCEL`.

mod checks;
mod method;
mod router;
mod server;

pub(crate) use self::checks::{CalledAuthority, refuse_authority};
pub(crate) use self::method::find_method;
pub(crate) use self::router::{internal_router, public_router};
pub use self::server::build_server;
pub(crate) use self::server::{GrpcServer, server_without_port};
#[cfg(test)]
pub(crate) use self::{
    checks::{AuthorityCheck, InstanceCheck},
    method::route_call,
    router::{internal_routes, public_routes},
};

#[cfg(test)]
#[path = "../test/grpc/mod.rs"]
pub(crate) mod tests;

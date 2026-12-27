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
//! The start of the data slots puts them together, for each slot. A call comes through the
//! files in this order:
//! - `server`: the server of the port, with its TLS, which checks the token of the call;
//! - `method`: where the call has its shard, if its method is for one. The `slot` module says which
//!   data slot has that shard, and grpc-compio takes the call there;
//! - `admission`: whether the port admits the call there, by its authority or its instance;
//! - `routes`: which services the port has;
//! - `service`: the service of the call, which runs it on the shard.
//!
//! A call for the whole server leaves the internal port after `method`, for the ctl slot, which
//! serves it (`slot::ctl`).
//!
//! The Go server leaves gRPC to grpc-go 1.85, and grpc-compio does what
//! grpc-go does where a client can tell: it checks the head of a request in
//! grpc-go's order, refuses it with the same HTTP status and code (D46), and
//! answers with the same headers. A read or a send of a message that fails
//! ends the call at once with its status, whatever the service returns after,
//! and a deadline that passes resets the call with `CANCEL`.

mod admission;
mod method;
mod routes;
mod server;
mod service;

pub(crate) use self::admission::{
    AuthorityCheck, CalledAuthority, InstanceCheck, check_instance_id,
};
#[cfg(test)]
pub(crate) use self::method::find_method;
pub(crate) use self::method::{opens_shard, route_call, route_internal_call};
pub(crate) use self::routes::{internal_routes, public_routes};
pub(crate) use self::server::GrpcServer;
pub use self::server::build_server;
pub(crate) use self::service::run_to_end;

#[cfg(test)]
#[path = "../test/grpc/mod.rs"]
pub(crate) mod tests;

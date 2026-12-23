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
//! The calls that a data server serves on the slot of their shard
//! The router of the calls of a data server
//! ([routing](../../../../../docs/rust/3-routing.md) §3, §7): it finds the shard
//! that a call is for, and answers what the Go server answers before it looks
//! the shard up, in the same order.
//!
//! grpc-compio takes the call to the slot of the shard first, by what
//! `placement` says of it. The services of the two ports
//! (`service`) then check the call and pass it to its shard, or serve the
//! calls for no shard: those of the health service
//! ([`oxia_dscp::health`]), and `GetShardAssignments`. Those of the
//! coordinator for the whole server cross to the service of the ctl slot.
//!
//! The call of a method whose request is one message is routed from that
//! message, which the transport reads first, as grpc-go decodes it before the
//! handler: a message that doesn't decode is answered with `Internal`, before
//! any refusal of the router's. The call of a client-streaming method is
//! routed from its headers, before any message.

mod placement;
mod router;
pub(crate) mod service;

pub(crate) use self::placement::{Placed, route_internal_call, route_public_call};

pub use self::router::{Route, route_internal, route_public, validate_authority};

// What the submodules use of the code of `router`, which was in this file
use self::router::make_refusal;

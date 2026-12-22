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

//! The router of the calls of a data server
//! ([routing](../../../../../docs/rust/3-routing.md) §3, §7): it finds the shard
//! that a call is for, and answers on the core that accepted the call what
//! the Go server answers before it looks the shard up, in the same order.
//! The routers of the two ports ([`service`]) then find the core that runs
//! the shard, in their core's copy ([`shards`]) of the table of the control
//! thread ([`table`]), and pass the call to it as a stream ([`stream`]). They
//! serve the calls for no shard themselves ([`no_shard`], [`health`]).
//!
//! The call of a method whose request is one message is routed from that
//! message, which the transport reads first, as grpc-go decodes it before the
//! handler: a message that doesn't decode is answered with `Internal`, before
//! any refusal of the router's. The call of a client-streaming method is
//! routed from its headers, before any message.

mod director;
pub mod inbox;
pub mod no_shard;
mod router;
pub mod service;
pub mod shards;
pub mod table;

// The calls that the router passes, and the health service, which it serves
// for no shard
pub use oxia_dscp::health;
pub use oxia_stream::{metadata, method, stream};

pub use self::router::{Route, route_internal, route_public, validate_authority};

// What the submodules use of the code of `router`, which was in this file
use self::router::refusal;

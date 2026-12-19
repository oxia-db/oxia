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

//! The controllers of the shards of a data server, from
//! `shards_director.go`.
//!
//! The router keeps the table of the shards and their cores
//! ([`Shards`](oxia_router::shards::Shards)), which is the map of Go's
//! director. What is left of the director is each shard's own slot: the
//! controller that serves it, a leader or a follower, which the coordinator's
//! and the leaders' calls create and switch, as Go's `GetOrCreateLeader` and
//! `GetOrCreateFollower` do, one at a time, as Go's director's lock has them.
//!
//! The gRPC servers of the calls that are for a shard, which the director
//! serves the streams of, are here too, as they call the director back:
//! `internal_rpc_server`, from `internal_rpc_server.go`, and
//! `public_rpc_server`, from `public_rpc_server.go`.

mod internal_rpc_server;
mod public_rpc_server;
mod shards_director;

pub use shards_director::*;

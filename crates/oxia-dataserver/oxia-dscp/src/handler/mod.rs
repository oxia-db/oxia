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

//! The calls of the coordinator to a shard, from `internal_rpc_server.go`:
//! each moves the shard of the data plane between terms and roles, or asks
//! its status. The data server passes each call to its handler, on the core
//! that runs the shard.

mod cluster;
mod handler;
mod messages;

pub use self::cluster::{get_info, get_shard_assignments, handshake, push_shard_assignments};
pub use self::handler::{
    add_follower, become_leader, delete_shard, freeze_shard, get_status, new_term, remove_observer,
};
pub use self::messages::key_sorting;

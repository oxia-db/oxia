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

//! The shards that a server leads without a coordinator.

use oxia_proto::replication::KeySortingType;

/// The shards that a server leads by itself from the start, as Go's standalone server.
#[derive(Debug, Clone, Copy)]
pub struct InitialShards {
    /// How many shards, from shard 0: 0 is taken as 1, as Go does.
    pub count: u32,
    /// How their keys sort. The shards created before keep their own.
    pub key_sorting: KeySortingType,
    /// Whether they keep the notifications of their changes for the clients.
    pub notifications_enabled: bool,
}

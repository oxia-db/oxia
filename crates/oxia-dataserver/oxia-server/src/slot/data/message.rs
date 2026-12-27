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

//! What a data slot is told.

use oxia_server_config::InitialShards;
use tokio::sync::oneshot;

use crate::error::DataServerError;

/// What a data slot is told by the ctl slot.
#[derive(Debug)]
pub(crate) enum ToData {
    /// `shard` was deleted, and so left its slot: it may come back on another
    /// one. It goes to every data slot, before the shard has a slot again.
    Left {
        /// The shard.
        shard: i64,
    },
    /// Lead `shards`, as the server starts. Only until the server of such
    /// shards embeds a coordinator.
    Lead {
        /// The shards that the ctl slot placed on the slot.
        shards: Vec<i64>,
        /// All the initial shards of the server, with what these start with.
        initial_shards: InitialShards,
        /// Gets the first failure, or that all of them lead.
        reply: oneshot::Sender<Result<(), DataServerError>>,
    },
}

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

//! The question where a shard is, and its answer.

use grpc_compio::routing::SlotId;
use tokio::sync::oneshot;

/// Where is `shard`? One that no slot has may be assigned one.
#[derive(Debug)]
pub struct FindOrAssign {
    /// The shard of a call.
    pub(crate) shard: i64,
    /// The instance that a call names which may have the shard assigned to a
    /// slot, if none has it: it must be the server's. None for a call that
    /// may only find the shard, as a client's, who may have come to the
    /// wrong server.
    pub(crate) instance_id: Option<String>,
    /// Gets the answer.
    pub(crate) reply: oneshot::Sender<Found>,
}

/// Where a shard is, and the instance that the server is bound to, which the
/// data slot that asks keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    /// On `slot`.
    Slot {
        /// The slot of the shard.
        slot: SlotId,
        /// None if the server has initial shards.
        instance_id: Option<String>,
    },
    /// On no slot.
    None {
        /// None if the server has initial shards.
        instance_id: Option<String>,
    },
    /// Unknown: no handshake has bound the server yet.
    NotInitialized,
}

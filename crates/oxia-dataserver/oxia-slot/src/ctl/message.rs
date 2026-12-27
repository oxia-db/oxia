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

//! What the ctl slot is told.

use grpc_compio::routing::SlotId;
use oxia_server_config::InitialShards;
use tokio::sync::oneshot;

use crate::error::SlotError;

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

/// What the ctl slot is told, by a data slot or as the server starts. Its mailbox gives the changes of
/// the table of shards one order. What a coordinator changes in the whole server comes as calls,
/// to `CtlService`.
#[derive(Debug)]
pub enum ToCtl {
    /// Where is `shard`? One that no slot has may be assigned one.
    FindOrAssign {
        /// The shard of a call.
        shard: i64,
        /// Whether the call opens the shard: if no slot has it, the ctl
        /// slot assigns it one. A read opens none: its client may have come to the
        /// wrong server.
        may_assign: bool,
        /// The instance that a call of the internal port names, which must be
        /// the server's for the shard to be assigned a slot.
        instance_id: Option<String>,
        /// Gets the answer.
        reply: oneshot::Sender<Found>,
    },
    /// `shard` was deleted on its slot. It comes before that slot asks again
    /// for the shard, or sends back any call for it.
    Left {
        /// The shard.
        shard: i64,
    },
    /// Have the data slots lead `shards`, as the server starts. Only until the
    /// server of such shards embeds a coordinator.
    Lead {
        /// All the initial shards of the server.
        shards: InitialShards,
        /// Told once they lead, and the data slots have their assignments.
        reply: oneshot::Sender<Result<(), SlotError>>,
    },
}

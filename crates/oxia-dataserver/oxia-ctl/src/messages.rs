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

//! What the ctl slot and the data slots tell each other.

use grpc_compio::routing::SlotId;
use oxia_error::ProtocolError;
use oxia_proto::replication::KeySortingType;
use tokio::sync::oneshot;

use crate::Assignments;
use crate::error::{LeadError, ManifestError, StandaloneError};

/// What the ctl slot is told, by a data slot or for a call that the slot serves. The mailbox of
/// the ctl slot gives the changes of the server one order: two coordinators may call at once, as
/// one takes over from the other.
#[derive(Debug)]
pub enum ToCtl {
    /// Where is `shard`?
    Find {
        /// The shard of a call.
        shard: i64,
        /// Whether the call opens the shard: if no slot has it, the ctl
        /// slot assigns it one.
        may_open: bool,
        /// The instance that a call of the internal port names, which must be
        /// the server's for the shard to be assigned.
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
    /// Give `assignments` to every data slot, from `PushShardAssignments`.
    Assign {
        /// A new version, whole.
        assignments: Box<Assignments>,
        /// Told once every data slot has them in its mailbox.
        reply: oneshot::Sender<Result<(), ProtocolError>>,
    },
    /// Have the data slots lead `shards`. Only in a standalone server, until
    /// its coordinator is embedded in it.
    Lead {
        /// All the shards of the server.
        shards: StandaloneShards,
        /// Told once they lead, and every data slot has their assignments.
        reply: oneshot::Sender<Result<(), StandaloneError>>,
    },
    /// Bind the server to `instance_id`, from `Handshake`. Never in a
    /// standalone server, which has no `MANIFEST`.
    Bind {
        /// The instance.
        instance_id: String,
        /// Gets what the `MANIFEST` says.
        reply: oneshot::Sender<Result<Bound, ProtocolError>>,
    },
}

/// Whether a handshake bound the server, as
/// [`Manifest::set_instance_id`](crate::manifest::Manifest::set_instance_id)
/// says.
pub type Bound = Result<bool, ManifestError>;

/// Where a shard is, and the instance that the server is bound to, which the
/// data slot keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    /// On `slot`.
    Slot {
        /// The slot of the shard.
        slot: SlotId,
        /// None in a standalone server.
        instance_id: Option<String>,
    },
    /// On no slot.
    None {
        /// None in a standalone server.
        instance_id: Option<String>,
    },
    /// Unknown: no handshake has bound the server yet.
    NotInitialized,
}

/// What a data slot is told by the ctl slot.
#[derive(Debug)]
pub enum ToData {
    /// A new version of the assignments, whole, and the slot's own.
    Assignments(Box<Assignments>),
    /// `shard` was deleted, and so left its slot: it may come back on another
    /// one. It goes to every data slot, before the shard has a slot again.
    Left {
        /// The shard.
        shard: i64,
    },
    /// Lead `shards`. Only in a standalone server, until its coordinator is
    /// embedded in it.
    Lead {
        /// The shards, which the ctl slot assigned to the slot.
        shards: Vec<i64>,
        /// How their keys sort.
        key_sorting: KeySortingType,
        /// Whether they keep the notifications of their changes.
        notifications_enabled: bool,
        /// Gets the first failure, or that all of them lead.
        reply: oneshot::Sender<Result<(), LeadError>>,
    },
}

/// The shards of a standalone server, which leads them from the start.
#[derive(Debug, Clone, Copy)]
pub struct StandaloneShards {
    /// How many shards, from shard 0: 0 is taken as 1, as Go does.
    pub count: u32,
    /// How their keys sort. The shards created before keep their own.
    pub key_sorting: KeySortingType,
    /// Whether they keep the notifications of their changes for the clients.
    pub notifications_enabled: bool,
}

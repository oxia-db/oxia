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

use crate::assignment::Assignments;
use grpc_compio::routing::SlotId;
use oxia_error::Status;
use oxia_key::compare::Encoder;
use tokio::sync::oneshot;

/// What a slot does with the calls that it gets, the ctl slot and the
/// data slots alike, each for itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotStatus {
    /// It knows no instance that the server is bound to: a data slot asks the
    /// ctl slot, and the ctl slot waits for a handshake.
    Pending,
    /// It serves every call.
    Serving,
    /// The server closes: it refuses the calls.
    Closing,
}

/// What a data slot tells the ctl slot.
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
}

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

/// What the ctl slot tells a data slot.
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
    /// embedded in it (see [`LeadError`]).
    Lead {
        /// The shards, which the ctl slot assigned to the slot.
        shards: Vec<i64>,
        /// How their keys sort: as they do already, if None.
        key_sorting: Option<Encoder>,
        /// Whether they keep the notifications of their changes.
        notifications_enabled: bool,
        /// Gets the first failure, or that all of them lead.
        reply: oneshot::Sender<Result<(), LeadError>>,
    },
}

/// A data slot failed to lead one of its shards.
#[derive(Debug, thiserror::Error)]
#[error("failed to lead shard {shard}: {source}")]
pub struct LeadError {
    /// The shard.
    pub shard: i64,
    /// Why: the status that the error of the shard is to the clients.
    pub source: Status,
}

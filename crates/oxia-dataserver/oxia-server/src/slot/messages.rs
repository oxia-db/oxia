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

use oxia_ctl::error::CtlError;
use oxia_ctl::{Binding, Found};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use tokio::sync::oneshot;

use crate::error::DataServerError;
use crate::server::StandaloneShards;

/// What the ctl slot is told, by a data slot or for a call that the slot serves. The mailbox of
/// the ctl slot gives the changes of the server one order: two coordinators may call at once, as
/// one takes over from the other.
#[derive(Debug)]
pub(crate) enum ToCtl {
    /// Where is `shard`?
    Find {
        /// The shard of a call.
        shard: i64,
        /// Whether the call opens the shard: if no slot has it, the ctl
        /// slot places it on one.
        may_open: bool,
        /// The instance that a call of the internal port names, which must be
        /// the server's for the shard to be placed.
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
    /// Give `assignments` to the data slots, from `PushShardAssignments`.
    Assign {
        /// A new version, whole.
        assignments: Box<ShardAssignments>,
        /// Told once they are the latest, for every data slot.
        reply: oneshot::Sender<Result<(), CtlError>>,
    },
    /// Have the data slots lead `shards`. Only in a standalone server, until
    /// its coordinator is embedded in it.
    Lead {
        /// All the shards of the server.
        shards: StandaloneShards,
        /// Told once they lead, and the data slots have their assignments.
        reply: oneshot::Sender<Result<(), DataServerError>>,
    },
    /// Bind the server to `instance_id`, from `Handshake`. Never in a
    /// standalone server, which has no `MANIFEST`.
    Bind {
        /// The instance.
        instance_id: String,
        /// Gets whether the handshake bound the server.
        reply: oneshot::Sender<Result<Binding, CtlError>>,
    },
}

/// What a data slot is told by the ctl slot.
#[derive(Debug)]
pub(crate) enum ToData {
    /// `shard` was deleted, and so left its slot: it may come back on another
    /// one. It goes to every data slot, before the shard has a slot again.
    Left {
        /// The shard.
        shard: i64,
    },
    /// Lead `shards`. Only in a standalone server, until its coordinator is
    /// embedded in it.
    Lead {
        /// The shards that the ctl slot placed on the slot.
        shards: Vec<i64>,
        /// All the shards of the server, with what these start with.
        standalone: StandaloneShards,
        /// Gets the first failure, or that all of them lead.
        reply: oneshot::Sender<Result<(), DataServerError>>,
    },
}

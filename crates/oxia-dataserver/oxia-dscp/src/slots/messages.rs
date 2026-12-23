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

//! What the ctl slot is told, one message at a time.

use oxia_dsapi::assignment::Assignments;
use oxia_dsapi::messages::ToCtl;
use oxia_error::ProtocolError;
use tokio::sync::oneshot;

use super::standalone::{StandaloneError, StandaloneShards};
use crate::manifest::ManifestError;

/// A message to the ctl slot. Its mailbox gives the changes of the server
/// one order: two coordinators may call at once, as one takes over from the
/// other.
#[derive(Debug)]
pub enum CtlMessage {
    /// From a data slot.
    Data(ToCtl),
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

impl From<ToCtl> for CtlMessage {
    fn from(message: ToCtl) -> Self {
        CtlMessage::Data(message)
    }
}

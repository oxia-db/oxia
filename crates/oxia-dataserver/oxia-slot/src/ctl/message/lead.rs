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

//! The start of a server that has initial shards. It is temporary: it goes with `initial_shards.rs`, once
//! such a server embeds a coordinator.

use oxia_config::InitialShards;
use tokio::sync::oneshot;

use crate::error::SlotError;

/// Have the data slots lead `shards`, as the server starts.
#[derive(Debug)]
pub struct Lead {
    /// All the initial shards of the server.
    pub shards: InitialShards,
    /// Told once they lead, and the data slots have their assignments.
    pub reply: oneshot::Sender<Result<(), SlotError>>,
}

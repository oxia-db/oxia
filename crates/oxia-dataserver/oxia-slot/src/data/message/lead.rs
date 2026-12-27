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

//! The start of a server that has initial shards, on a data slot. It is temporary: it goes with `initial`.

use oxia_config::InitialShards;
use tokio::sync::oneshot;

use crate::error::SlotError;

/// Lead `shards`, as the server starts.
#[derive(Debug)]
pub struct Lead {
    /// The shards that the ctl slot placed on the slot.
    pub(crate) shards: Vec<i64>,
    /// All the initial shards of the server, with what these start with.
    pub(crate) initial_shards: InitialShards,
    /// Gets the first failure, or that all of them lead.
    pub(crate) reply: oneshot::Sender<Result<(), SlotError>>,
}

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

//! The states of a shard, and of its split.

use crate::io::oxia::proto::v1::{ShardMetadata, ShardStatus, SplitMetadata, SplitPhase};

#[cfg(test)]
#[path = "../test/metadata_ext/shard.rs"]
mod tests;

impl ShardMetadata {
    /// Its status, which is unknown if this version doesn't know it, as Go's `GetStatusOrDefault`.
    #[must_use]
    pub fn status_or_default(&self) -> ShardStatus {
        self.status.as_known().unwrap_or_default()
    }

    /// Whether it is a child of a split that hasn't ended: until then, its parent has its keys.
    #[must_use]
    pub fn is_split_child(&self) -> bool {
        self.split.is_set() && self.split.child_shard_ids.is_empty()
    }
}

impl SplitMetadata {
    /// Its phase, which is the first one if this version doesn't know it, as Go's `GetPhaseOrDefault`.
    #[must_use]
    pub fn phase_or_default(&self) -> SplitPhase {
        self.phase.as_known().unwrap_or_default()
    }
}

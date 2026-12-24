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

//! Why a data slot failed to lead one of its shards.

use oxia_error::Status;

/// A data slot failed to lead one of its shards.
#[derive(Debug, thiserror::Error)]
#[error("failed to lead shard {shard}: {source}")]
pub struct LeadError {
    /// The shard.
    pub shard: i64,
    /// Why: the status that the error of the shard is to the clients.
    pub source: Status,
}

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

//! Why the log of a shard fails.

use oxia_key::error::InvalidNamespace;

/// Why the log of a shard fails.
#[derive(Debug, thiserror::Error)]
pub enum WalError {
    /// fanwal failed: [`fanwal::Error::Failed`] once the log stopped, which
    /// takes a new controller to open it again.
    #[error("{0}")]
    Log(#[from] fanwal::Error),
    /// The namespace can't name the directory of a log.
    #[error("{source}")]
    InvalidNamespace {
        /// Why.
        #[source]
        source: InvalidNamespace,
    },
    /// An entry of the log doesn't decode.
    #[error("the entry at offset {offset} of the log doesn't decode: {source}")]
    Decode {
        /// The offset of the entry.
        offset: i64,
        /// Why.
        #[source]
        source: buffa::DecodeError,
    },
    /// The log put an entry at another offset than the one the entry holds:
    /// an append before it failed, and the ones after it moved down.
    #[error("the entry of offset {expected} was appended at offset {actual}")]
    Misplaced {
        /// The offset that the entry holds.
        expected: i64,
        /// The offset that the log gave it.
        actual: i64,
    },
}

impl WalError {
    /// Whether the log stopped, and only a new one can go on.
    #[must_use]
    pub fn is_failed(&self) -> bool {
        matches!(self, WalError::Log(fanwal::Error::Failed(_)))
    }
}

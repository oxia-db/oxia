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

//! Why a log entry doesn't apply.

use buffa::DecodeError;
use oxia_db as db;

/// Why a log entry doesn't apply.
#[derive(Debug, thiserror::Error)]
pub enum StateMachineError {
    /// The value of the entry doesn't decode.
    #[error("invalid log entry: {0}")]
    InvalidEntry(#[source] DecodeError),
    /// The value of the entry holds no request that this version knows.
    // Go's message
    #[error("unknown proposal type")]
    UnknownEntryType,
    /// The entry of a leader holds other than one write request, as a
    /// leader appends one per entry.
    // Go's message
    #[error("expected a single write request in the log entry, found {0}")]
    WriteRequestCount(usize),
    /// The database failed to apply a request of the entry.
    #[error("{0}")]
    Db(#[from] db::DbError),
}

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

//! Why the `MANIFEST` couldn't be read or written.

use std::path::PathBuf;

/// Why the `MANIFEST` couldn't be read or written, or the server couldn't be
/// bound.
#[derive(Debug, thiserror::Error)]
pub enum ManifestError {
    /// The `MANIFEST` couldn't be read.
    #[error("failed to read {}: {source}", path.display())]
    Read {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// The `MANIFEST` isn't the JSON of its document.
    #[error("failed to decode {}: {source}", path.display())]
    Decode {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: serde_json::Error,
    },
    /// The `MANIFEST` couldn't be written.
    #[error("failed to write {}: {source}", path.display())]
    Write {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// An empty instance id, which binds nothing.
    #[error("instance id must not be empty")]
    EmptyInstanceId,
    /// The server is bound to another instance: Go's `ErrFailedPrecondition`,
    /// which `Handshake` answers with `MISMATCH`.
    #[error("failed precondition: instance id {id:?}, bound to {bound:?}")]
    OtherInstanceId {
        /// The id it was asked to bind.
        id: String,
        /// The id it is bound to.
        bound: String,
    },
}

#[cfg(test)]
#[path = "../test/error/manifest.rs"]
mod tests;

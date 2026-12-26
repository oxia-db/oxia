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

//! The error of the database.

use std::path::PathBuf;

use oxia_key::error::KeyError;

/// Why the database fails a call.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    /// The namespace can't name a directory of the data directory.
    #[error("{0}")]
    InvalidNamespace(#[from] KeyError),
    /// The marker of the store names no key encoding.
    #[error("unknown key encoding {name:?} in the marker of the store in {}", dir.display())]
    UnknownKeyEncoding {
        /// The directory of the store.
        dir: PathBuf,
        /// The name in the marker.
        name: String,
    },
    /// The store has no marker of its key encoding: it is in the encoding
    /// before them, which roble can't read. A Go server of 0.15 or later
    /// converts it when it opens it (D20).
    #[error(
        "the store in {} has no key encoding marker: it is in the encoding before 0.15, which a \
         Go server of 0.15 or later converts when it opens it",
        dir.display()
    )]
    LegacyEncoding {
        /// The directory of the store.
        dir: PathBuf,
    },
    /// The store couldn't be opened.
    #[error("failed to open the store in {}: {source}", dir.display())]
    Open {
        /// The directory of the store.
        dir: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// The store failed.
    #[error("{0}")]
    Store(#[from] roble::Error),
}

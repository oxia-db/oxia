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

//! The error of the changes of the whole server.

use std::path::PathBuf;

use oxia_error::{Code, ProtocolError, Status};

/// Why a change of the whole server fails.
#[derive(Debug, thiserror::Error)]
pub enum CtlError {
    /// The server closes, and changes nothing any more, as Go's `ErrResourceUnavailable`.
    #[error("{}", ProtocolError::ResourceUnavailable)]
    Closing,
    /// The `MANIFEST` couldn't be read.
    #[error("failed to read {}: {source}", path.display())]
    ReadManifest {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// The `MANIFEST` isn't the JSON of its document.
    #[error("failed to decode {}: {source}", path.display())]
    DecodeManifest {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: serde_json::Error,
    },
    /// The `MANIFEST` couldn't be written.
    #[error("failed to write {}: {source}", path.display())]
    WriteManifest {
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
    /// A data slot of a standalone server failed to lead one of its shards.
    #[error("failed to lead shard {shard}: {source}")]
    Lead {
        /// The shard.
        shard: i64,
        /// Why: the status that the error of the shard is to the clients.
        source: Status,
    },
    /// A data slot stopped before it led its shards.
    #[error("a data slot stopped")]
    SlotStopped,
}

impl From<CtlError> for Status {
    fn from(error: CtlError) -> Self {
        match error {
            CtlError::Closing => ProtocolError::ResourceUnavailable.into(),
            CtlError::EmptyInstanceId => Status::invalid_argument(error.to_string()),
            // As grpc-go answers an error that is no status
            _ => Status::new(Code::Unknown, error.to_string()),
        }
    }
}

#[cfg(test)]
#[path = "test/error.rs"]
mod tests;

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

//! The error of the slots.

use std::io;
use std::path::PathBuf;

use grpc_compio::transport;
use oxia_error::{Code, ProtocolError, Status};
use oxia_rpc::error::GrpcServerError;
use oxia_tls::TlsError;

/// Why the slots of a server don't start, or fail once they do, and why a change of the whole server
/// fails. A call fails with a [`Status`], which that of a change is made from.
///
/// The name of a variant is the thing, then what went wrong with it.
#[derive(Debug, thiserror::Error)]
pub enum SlotError {
    /// The TLS of a port can't be configured.
    #[error(transparent)]
    TlsInvalid(#[from] TlsError),
    /// A port can't be bound, of a data slot or of the metrics.
    #[error("failed to start the {name} server on {bind_address}: {source}")]
    BindFailed {
        /// The name of the port.
        name: String,
        /// The address, as the configuration gives it.
        bind_address: String,
        /// Why.
        source: io::Error,
    },
    /// The server closes, and changes nothing any more, as Go's `ErrResourceUnavailable`.
    #[error("{}", ProtocolError::ResourceUnavailable)]
    ServerClosing,
    /// The `MANIFEST` couldn't be read.
    #[error("failed to read {}: {source}", path.display())]
    ManifestReadFailed {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// The `MANIFEST` isn't the JSON of its document.
    #[error("failed to decode {}: {source}", path.display())]
    ManifestInvalid {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: serde_json::Error,
    },
    /// The `MANIFEST` couldn't be written.
    #[error("failed to write {}: {source}", path.display())]
    ManifestWriteFailed {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// An empty instance id, which binds nothing.
    #[error("instance id must not be empty")]
    InstanceIdEmpty,
    /// The server is bound to another instance: Go's `ErrFailedPrecondition`,
    /// which `Handshake` answers with `MISMATCH`.
    #[error("failed precondition: instance id {id:?}, bound to {bound:?}")]
    InstanceIdMismatch {
        /// The id it was asked to bind.
        id: String,
        /// The id it is bound to.
        bound: String,
    },
    /// The server failed to lead one of its initial shards, as Go's `NewStandalone` fails when
    /// a shard refuses its term or its leadership.
    #[error("failed to lead shard {shard}: {source}")]
    LeadershipFailed {
        /// The shard.
        shard: i64,
        /// Why: the status that the error of the shard is to the clients.
        source: Status,
    },
    /// The thread of a slot failed: it panicked, or one of its servers can't start, such as one
    /// whose authentication can't be configured.
    #[error(transparent)]
    ThreadFailed(#[from] transport::Error),
    /// A slot has stopped, and no longer answers.
    #[error("the data server has stopped")]
    SlotStopped,
}

impl SlotError {
    /// Makes the error of the port `name`, which can't be bound to `bind_address`, from why.
    pub fn bind(name: &str, bind_address: &str) -> impl FnOnce(io::Error) -> Self {
        move |source| SlotError::BindFailed {
            name: name.to_owned(),
            bind_address: bind_address.to_owned(),
            source,
        }
    }
}

/// The server of a port can't be made.
impl From<GrpcServerError> for SlotError {
    fn from(error: GrpcServerError) -> Self {
        match error {
            GrpcServerError::TlsInvalid(source) => SlotError::TlsInvalid(source),
            GrpcServerError::BindFailed {
                name,
                bind_address,
                source,
            } => SlotError::BindFailed {
                name,
                bind_address,
                source,
            },
        }
    }
}

impl From<SlotError> for Status {
    fn from(error: SlotError) -> Self {
        match error {
            SlotError::ServerClosing => ProtocolError::ResourceUnavailable.into(),
            SlotError::InstanceIdEmpty => Status::invalid_argument(error.to_string()),
            // As grpc-go answers an error that is no status
            _ => Status::new(Code::Unknown, error.to_string()),
        }
    }
}

#[cfg(test)]
#[path = "test/error.rs"]
mod tests;

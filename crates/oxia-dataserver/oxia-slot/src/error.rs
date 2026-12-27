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

use grpc_compio::transport;
use oxia_error::Status;
use oxia_tls::TlsError;

use crate::ctl::error::CtlError;

/// Why the slots of a server don't start, or fail once they do. A call fails with a [`Status`].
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
    /// The ctl refused: the `MANIFEST` can't be opened, or the server closes as its initial shards
    /// are placed.
    #[error(transparent)]
    ControlFailed(#[from] CtlError),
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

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

use std::io;

use grpc_compio::transport;
use oxia_dsapi::error::LeadError;
use oxia_dscp::error::ManifestError;
use oxia_tls::TlsError;

use crate::error::OptionsError;

/// Why a server couldn't start.
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    /// The options are refused.
    #[error(transparent)]
    Options(#[from] OptionsError),
    /// The TLS of a port, or of the replication, can't be configured.
    #[error(transparent)]
    Tls(#[from] TlsError),
    /// The `MANIFEST` couldn't be opened.
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    /// A port can't be bound.
    #[error(transparent)]
    Bind(#[from] BindError),
    /// The port of the metrics can't be bound.
    #[error(transparent)]
    Metrics(#[from] oxia_metrics::StartError),
    /// A standalone server failed to lead one of its shards, as Go's
    /// `NewStandalone` fails when a shard refuses its term or its leadership.
    #[error(transparent)]
    Lead(#[from] LeadError),
    /// A slot failed as it started, such as when the authentication of a port
    /// can't be configured.
    #[error(transparent)]
    Slot(#[from] SlotError),
}

/// A port that can't be bound.
#[derive(Debug, thiserror::Error)]
#[error("failed to start the {name} server on {bind_address}: {source}")]
pub struct BindError {
    pub(crate) name: String,
    pub(crate) bind_address: String,
    pub(crate) source: io::Error,
}

/// Why a server that served failed: every slot has stopped then.
#[derive(Debug, thiserror::Error)]
pub enum SlotError {
    /// A task of a slot panicked: a shard may be half-updated.
    #[error("{slot} panicked: {message}")]
    Panicked {
        /// The name of the slot.
        slot: String,
        /// The message of the panic.
        message: String,
    },
    /// A slot failed.
    #[error(transparent)]
    Failed(#[from] transport::Error),
    /// Every slot has stopped without a failure, or after one that a wait
    /// returned already.
    #[error("the data server has stopped")]
    Stopped,
}

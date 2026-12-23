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

use oxia_dsapi::server::BindError;
use oxia_dscp::slots::StandaloneError;
use oxia_tls::TlsError;

use crate::manifest::ManifestError;
use crate::option::OptionsError;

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
    /// The shards of a standalone server don't lead, as Go's `NewStandalone`
    /// fails when a shard refuses its term or its leadership.
    #[error(transparent)]
    Standalone(#[from] StandaloneError),
    /// A slot failed as it started, such as when the authentication of a port
    /// can't be configured.
    #[error(transparent)]
    Slot(#[from] SlotError),
    /// compio couldn't start, such as when the process may open no more files.
    #[error("failed to start compio: {0}")]
    Runtime(#[from] io::Error),
}

/// Why a server that served stopped by itself: every slot has stopped then.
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
    Failed(#[from] grpc_compio::transport::Error),
}

impl From<transport::Error> for StartError {
    fn from(error: transport::Error) -> Self {
        SlotError::from(error).into()
    }
}

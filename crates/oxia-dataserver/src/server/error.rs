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

use oxia_common::metric;
use oxia_common::rpc::auth::ProviderError;
use oxia_common::rpc::grpc::Status;
use oxia_common::rpc::grpc_server;
use oxia_common::security::TlsError;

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
    /// The authentication of a port can't be configured, as Go's
    /// `NewAuthenticationProvider` refuses its options.
    #[error(transparent)]
    Auth(#[from] ProviderError),
    /// The `MANIFEST` couldn't be opened.
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    /// A port couldn't be bound.
    #[error(transparent)]
    Bind(#[from] grpc_server::StartError),
    /// The port of the metrics couldn't be bound.
    #[error(transparent)]
    Metrics(#[from] metric::StartError),
    /// A thread stopped as it started.
    #[error(transparent)]
    Thread(#[from] ThreadError),
    /// The snapshots that a previous run left in the database directory
    /// couldn't be removed.
    #[error("failed to delete database snapshots: {0}")]
    Snapshots(roble::Error),
    /// The options ask for what the [`Host`](super::Host) of
    /// [`Server::start_on`](super::Server::start_on) doesn't serve.
    #[error("a host doesn't serve {0}")]
    Unsupported(&'static str),
    /// A core of a server on a [`Host`](super::Host) stopped as it started.
    #[error("a core stopped as the server started")]
    Stopped,
    /// A standalone server failed to lead one of its shards, as Go's
    /// `NewStandalone` fails when a shard refuses its term or its leadership.
    #[error("failed to lead shard {shard}: {source}")]
    Lead {
        /// The shard.
        shard: i64,
        /// Why: the status that the error of the shard is to the clients.
        source: Status,
    },
}

/// Why a thread of a server stopped before the server closed.
#[derive(Debug, thiserror::Error)]
pub enum ThreadError {
    /// compio couldn't start on it, such as when the process may open no
    /// more files.
    #[error("failed to start compio on {thread}: {source}")]
    Runtime {
        /// The name of the thread.
        thread: String,
        /// Why.
        source: io::Error,
    },
    /// It panicked, or a task of its own did.
    #[error("{thread} panicked: {message}")]
    Panicked {
        /// The name of the thread.
        thread: String,
        /// The message of the panic.
        message: String,
    },
}

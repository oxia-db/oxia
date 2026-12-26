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

//! The error of the data server, and the answer to a request that doesn't decode.

use std::io;
use std::path::PathBuf;

use buffa::DecodeError;
use grpc_compio::transport;
use oxia_config::ResolveDirError;
use oxia_ctl::error::CtlError;
use oxia_error::{Code, Status};
use oxia_tls::TlsError;
use oxia_yaml::CodecError;

/// Why the data server doesn't start, or fails once it does. A call fails with a [`Status`].
#[derive(Debug, thiserror::Error)]
pub enum DataServerError {
    /// The context of the server was cancelled before the server was ready. Nothing failed.
    #[error("the context was cancelled before the server was ready")]
    Cancelled,
    /// The configuration file can't be read, or isn't the YAML of a configuration.
    #[error(transparent)]
    ReadConfig(#[from] CodecError),
    /// A directory of the configuration can't be made absolute: the current directory can't be
    /// read.
    #[error(transparent)]
    ResolveDir(#[from] ResolveDirError),
    /// The WAL and the database have the same directory.
    #[error(
        "wal dir {wal_dir:?} and data dir {data_dir:?} are the same directory, which the WAL and the \
         database cannot share: use another wal dir, and to keep the data of an existing node, move \
         the WAL segment files (*.txnx, *.idxx, *.txn, *.idx) of each <namespace>/shard-<id> \
         directory into the same path under it"
    )]
    SameDir {
        /// The directory of the WAL, as the configuration gives it.
        wal_dir: PathBuf,
        /// The directory of the database, as the configuration gives it.
        data_dir: PathBuf,
    },
    /// The cache of the WAL has a negative size.
    #[error("wal cacheSizeMB must be positive, got {cache_size_mb}")]
    InvalidWalCacheSize {
        /// The size, in MiB.
        cache_size_mb: i64,
    },
    /// The TLS of a port, or of the replication, can't be configured.
    #[error(transparent)]
    Tls(#[from] TlsError),
    /// A port can't be bound.
    #[error("failed to start the {name} server on {bind_address}: {source}")]
    Bind {
        /// The name of the port.
        name: String,
        /// The address, as the configuration gives it.
        bind_address: String,
        /// Why.
        source: io::Error,
    },
    /// The port of the metrics can't be bound.
    #[error(transparent)]
    Metrics(#[from] oxia_metrics::StartError),
    /// The `MANIFEST` can't be opened.
    #[error(transparent)]
    Ctl(#[from] CtlError),
    /// A standalone server failed to lead one of its shards, as Go's `NewStandalone` fails when
    /// a shard refuses its term or its leadership.
    #[error("failed to lead shard {shard}: {source}")]
    Lead {
        /// The shard.
        shard: i64,
        /// Why: the status that the error of the shard is to the clients.
        source: Status,
    },
    /// A slot failed, such as one that can't configure the authentication of a port as it
    /// starts.
    #[error(transparent)]
    Slot(#[from] transport::Error),
    /// A task of a slot panicked: a shard may be half-updated.
    #[error("{slot} panicked: {message}")]
    Panicked {
        /// The name of the slot.
        slot: String,
        /// The message of the panic.
        message: String,
    },
    /// A slot has stopped, and no longer answers.
    #[error("the data server has stopped")]
    Stopped,
}

impl DataServerError {
    /// Makes the error of the port `name`, which can't be bound to `bind_address`, from why.
    pub(crate) fn bind(name: &str, bind_address: &str) -> impl FnOnce(io::Error) -> Self {
        move |source| DataServerError::Bind {
            name: name.to_owned(),
            bind_address: bind_address.to_owned(),
            source,
        }
    }
}

/// The status of a request message that doesn't decode, as grpc-go answers it.
#[must_use]
pub(crate) fn decode_error(error: DecodeError) -> Status {
    Status::new(
        Code::Internal,
        format!("error decoding the request message: {error}"),
    )
}

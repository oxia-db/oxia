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

//! The error of the configuration.

use std::path::PathBuf;

use oxia_config::ResolveDirError;
use oxia_yaml::CodecError;

/// Why a configuration can't be read, or is refused.
///
/// The name of a variant is the thing, then what went wrong with it.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The file can't be read, or isn't the YAML of a configuration.
    #[error(transparent)]
    FileInvalid(#[from] CodecError),
    /// A directory can't be made absolute: the current directory can't be read.
    #[error(transparent)]
    DirectoryUnresolved(#[from] ResolveDirError),
    /// The WAL and the database have the same directory.
    #[error(
        "wal dir {wal_dir:?} and data dir {data_dir:?} are the same directory, which the WAL and the \
         database cannot share: use another wal dir, and to keep the data of an existing node, move \
         the WAL segment files (*.txnx, *.idxx, *.txn, *.idx) of each <namespace>/shard-<id> \
         directory into the same path under it"
    )]
    DirectoryConflict {
        /// The directory of the WAL, as the configuration gives it.
        wal_dir: PathBuf,
        /// The directory of the database, as the configuration gives it.
        data_dir: PathBuf,
    },
}

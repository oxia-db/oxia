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

//! Why the options of a data server are refused.

use std::io;
use std::path::PathBuf;

use oxia_yaml::CodecError;

/// Why the options of a data server are refused.
#[derive(Debug, thiserror::Error)]
pub enum OptionsError {
    /// The configuration file can't be read.
    #[error(transparent)]
    Read(#[from] CodecError),
    /// A directory can't be made absolute: the current directory can't be
    /// read.
    #[error("failed to resolve the directory {}: {source}", dir.display())]
    ResolveDir {
        /// The directory, as the options give it.
        dir: PathBuf,
        /// Why the current directory can't be read.
        #[source]
        source: io::Error,
    },
    /// The WAL and the database have the same directory.
    #[error(
        "wal dir {wal_dir:?} and data dir {data_dir:?} are the same directory, which the WAL and the \
         database cannot share: use another wal dir, and to keep the data of an existing node, move \
         the WAL segment files (*.txnx, *.idxx, *.txn, *.idx) of each <namespace>/shard-<id> \
         directory into the same path under it"
    )]
    SameDir {
        /// The directory of the WAL, as the options give it.
        wal_dir: PathBuf,
        /// The directory of the database, as the options give it.
        data_dir: PathBuf,
    },
    /// The cache of the WAL has a negative size, as Go's `Validate` rejects.
    #[error("wal cacheSizeMB must be positive, got {cache_size_mb}")]
    InvalidWalCacheSize {
        /// The size, in MiB.
        cache_size_mb: i64,
    },
}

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

//! The reader of the files of a snapshot, from `kv_pebble_snapshot_reader.go`.

use std::fmt;
use std::path::{Path, PathBuf};

use oxia_key::compare::Encoder;
use roble::{Db, Fs, Options};

use super::{Comparison, GetBuf, StoreEnv, formats};
use crate::DbError;

/// The files of a snapshot, opened read-only, as Go's `SnapshotReader`: the
/// values are exactly those that the files hold.
pub(crate) struct SnapshotReader<F: Fs> {
    db: Db<F>,
    encoder: Encoder,
}

impl<F: Fs> fmt::Debug for SnapshotReader<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapshotReader")
            .field("encoder", &self.encoder)
            .finish_non_exhaustive()
    }
}

/// Opens the files of the snapshot in `path` read-only, with the key encoding
/// that their marker records, as Go's `OpenSnapshotReader`. The files are left
/// as they are.
///
/// # Errors
///
/// - [`DbError::SnapshotKeyEncoding`]: the marker can't be read, or names no
///   encoding.
/// - [`DbError::OpenSnapshot`]: the files hold no store that opens.
pub(crate) async fn open_snapshot_reader<F: Fs>(
    env: &StoreEnv<F>,
    path: &Path,
) -> Result<SnapshotReader<F>, DbError> {
    let encoder = formats::key_encoder(&env.fs, path, None)
        .await
        .map_err(|source| DbError::SnapshotKeyEncoding {
            path: path.to_owned(),
            source: Box::new(source),
        })?;
    let db = roble::open_read_only(env, path, Options::new())
        .await
        .map_err(|source| DbError::OpenSnapshot {
            path: PathBuf::from(path),
            source,
        })?;
    Ok(SnapshotReader { db, encoder })
}

impl<F: Fs> SnapshotReader<F> {
    /// Reads the value of `key` into `buf`, and returns whether there is one,
    /// as Go's `Get`. On `true`, [`GetBuf::key`] and [`GetBuf::value`] hold
    /// the key and its value.
    ///
    /// # Errors
    ///
    /// - [`DbError::PointReadsOnly`]: `comparison` isn't `Equal`.
    /// - [`DbError::Store`]: the read failed.
    pub(crate) async fn get(
        &self,
        key: &[u8],
        comparison: Comparison,
        buf: &mut GetBuf,
    ) -> Result<bool, DbError> {
        if comparison != Comparison::Equal {
            return Err(DbError::PointReadsOnly(comparison));
        }
        let GetBuf {
            read,
            encoded,
            key: found,
        } = buf;
        found.clear();
        let k = self.encoder.encode(key, encoded);
        if !self.db.get_into(k, comparison, read).await? {
            return Ok(false);
        }
        found.extend_from_slice(key);
        Ok(true)
    }

    /// Closes the files, as Go's `Close`.
    ///
    /// # Errors
    ///
    /// [`DbError::Store`]: the store failed to close.
    pub(crate) async fn close(self) -> Result<(), DbError> {
        self.db.close().await?;
        Ok(())
    }
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/kvstore/snapshot_reader.rs"]
pub mod tests;

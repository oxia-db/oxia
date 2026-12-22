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

//! The checkpoints of a database, from `db_checkpoint.go`.

use std::path::Path;

use roble::{FileFs, Fs};

use super::kvstore::{GetBuf, Snapshot, StoreEnv, open_snapshot_reader};
use super::term::TERM_KEY;
use super::{COMMIT_OFFSET_KEY, DbError, INVALID_OFFSET, INVALID_TERM, read_number};

/// A snapshot of the files of a database, taken by the controller of its
/// shard, as Go's `Checkpoint`. [`Snapshot::close`] removes the files. The
/// commit offset and the term are in the files: [`read_checkpoint`] reads
/// them.
#[derive(Debug)]
pub struct Checkpoint<F: Fs = FileFs> {
    /// The files.
    pub snapshot: Snapshot<F>,
    /// The generation of the database that the checkpoint was taken from
    /// ([`Factory::database_generation`](super::kvstore::Factory::database_generation)),
    /// which the `with_database` of the controllers compares.
    pub generation: u64,
}

/// The commit offset and the term that the files of the checkpoint in `path`
/// hold, as Go's `ReadCheckpoint`: the last entry applied to them, exactly,
/// and the term they were written under. A database without a commit yet
/// reports [`INVALID_OFFSET`], and one without a term [`INVALID_TERM`].
///
/// # Errors
///
/// [`DbError::ReadCheckpoint`]: the files hold no store that opens, or a
/// record of the two isn't a number.
pub async fn read_checkpoint<F: Fs>(env: &StoreEnv<F>, path: &Path) -> Result<(i64, i64), DbError> {
    let failed = |step| {
        move |source| DbError::ReadCheckpoint {
            step,
            source: Box::new(source),
        }
    };
    let reader = open_snapshot_reader(env, path)
        .await
        .map_err(failed("open the checkpoint"))?;
    let mut buf = GetBuf::new();
    let read = async {
        let commit_offset = read_number(&reader, COMMIT_OFFSET_KEY, &mut buf)
            .await
            .map_err(failed("read the commit offset of the checkpoint"))?;
        let term = read_number(&reader, TERM_KEY, &mut buf)
            .await
            .map_err(failed("read the term of the checkpoint"))?;
        Ok::<_, DbError>((
            commit_offset.unwrap_or(INVALID_OFFSET),
            term.unwrap_or(INVALID_TERM),
        ))
    };
    let read = read.await;
    let closed = reader.close().await;
    let read = read?;
    closed?;
    Ok(read)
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
#[path = "test/checkpoint.rs"]
pub mod tests;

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

use super::Factory;
use crate::db::term::TERM_KEY;
use crate::db::{COMMIT_OFFSET_KEY, read_number};
use crate::kvstore::{GetBuf, Snapshot, open_snapshot_reader};
use crate::{DbError, INVALID_OFFSET, INVALID_TERM};

/// A snapshot of the files of a database, taken by its shard, as Go's
/// `Checkpoint`. [`Snapshot::close`] removes the files. The offset of the last entry applied and
/// the term are in the files: [`Factory::read_checkpoint`] reads them.
#[derive(Debug)]
pub struct Checkpoint<F: Fs = FileFs> {
    /// The files.
    pub snapshot: Snapshot<F>,
    /// The [generation](Factory::generation) of the database that the checkpoint was taken from: the
    /// one on disk is still that one while its generation is the same.
    pub generation: u64,
}

/// What the files of a checkpoint hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointState {
    /// The offset of the last entry applied to them, exactly, or [`INVALID_OFFSET`].
    pub applied_offset: i64,
    /// The term that they were written under, or [`INVALID_TERM`].
    pub term: i64,
}

impl<F: Fs> Factory<F> {
    /// What the files of the checkpoint in `path` hold, as Go's `ReadCheckpoint`.
    ///
    /// # Errors
    ///
    /// [`DbError::ReadCheckpoint`]: the files hold no store that opens, or a
    /// record of the two isn't a number.
    pub async fn read_checkpoint(&self, path: &Path) -> Result<CheckpointState, DbError> {
        let failed = |step| {
            move |source| DbError::ReadCheckpoint {
                step,
                source: Box::new(source),
            }
        };
        let reader = open_snapshot_reader(&self.env, path)
            .await
            .map_err(failed("open the checkpoint"))?;
        let mut buf = GetBuf::new();
        let read = async {
            let applied_offset = read_number(&reader, COMMIT_OFFSET_KEY, &mut buf)
                .await
                .map_err(failed("read the commit offset of the checkpoint"))?;
            let term = read_number(&reader, TERM_KEY, &mut buf)
                .await
                .map_err(failed("read the term of the checkpoint"))?;
            Ok::<_, DbError>(CheckpointState {
                applied_offset: applied_offset.unwrap_or(INVALID_OFFSET),
                term: term.unwrap_or(INVALID_TERM),
            })
        };
        let read = read.await;
        let closed = reader.close().await;
        let read = read?;
        closed?;
        Ok(read)
    }
}

#[cfg(test)]
#[path = "../test/factory/checkpoint.rs"]
mod tests;

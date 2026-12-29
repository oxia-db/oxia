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

//! The snapshots of a store, from `kv_pebble_snapshot.go`: a checkpoint of the
//! store's files, which a leader reads chunk by chunk to send them to a
//! follower.

use std::collections::VecDeque;
use std::fmt;
use std::path::{Path, PathBuf};

use roble::{Access, Disk, FileFs, Fs, ReadBuf};

use super::changes::changed;
use super::{Kv, formats, remove_all};
use crate::DbError;

/// The largest chunk of a file of a [`Snapshot`], in bytes, as Go's
/// `MaxSnapshotChunkSize`.
pub(super) const MAX_SNAPSHOT_CHUNK_SIZE: u64 = 1024 * 1024;

/// Takes a snapshot of `kv`, as Go's `newPebbleSnapshot`: see
/// [`Kv::snapshot`].
pub(super) async fn new_snapshot<F: Fs>(kv: &Kv<F>) -> Result<Snapshot<F>, DbError> {
    let n = kv.snapshot_counter.get() + 1;
    kv.snapshot_counter.set(n);
    let path = kv.snapshots_dir.join(format!("snapshot-{n}"));
    if formats::holds_files(&kv.fs, &path).await? {
        return Err(DbError::SnapshotExists { dir: path });
    }
    changed(&kv.dir, kv.db.checkpoint(&path).await)?;
    kv.fs
        .link(
            &kv.dir.join(formats::MARKER_FILE_NAME),
            &path.join(formats::MARKER_FILE_NAME),
        )
        .await?;
    let mut files: Vec<(String, u64)> = kv
        .fs
        .list(&path)
        .await?
        .into_iter()
        .filter(|entry| !entry.is_dir)
        .map(|entry| (entry.name.to_string_lossy().into_owned(), entry.size))
        .collect();
    files.sort();
    Ok(Snapshot {
        fs: kv.fs.clone(),
        path,
        files: files.into(),
        next_index: 0,
        file: None,
    })
}

/// The files of a database as they were when it was taken, read chunk by chunk,
/// as Go's `pebbleSnapshot`: in the order of their
/// names, each in chunks of at most 1 MiB, and one
/// chunk for an empty file.
///
/// A snapshot dropped without [`close`](Self::close) leaves its files behind
/// until the server starts again.
pub struct Snapshot<F: Fs = FileFs> {
    fs: F,
    path: PathBuf,
    /// The names of the files left to read, and their sizes, which a
    /// checkpoint never changes.
    files: VecDeque<(String, u64)>,
    /// The index of the next chunk, in the first of `files`.
    next_index: i32,
    /// The file being read.
    file: Option<F::Disk>,
}

impl<F: Fs> fmt::Debug for Snapshot<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot")
            .field("path", &self.path)
            .field("files", &self.files)
            .field("next_index", &self.next_index)
            .field("reading", &self.file.is_some())
            .finish()
    }
}

/// A chunk of a file of a [`Snapshot`], as Go's `SnapshotChunk`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotChunk {
    name: String,
    index: i32,
    total_count: i32,
    content: Vec<u8>,
}

impl SnapshotChunk {
    /// The name of the file, in the directory of the database.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The index of the chunk in its file, from 0.
    #[must_use]
    pub fn index(&self) -> i32 {
        self.index
    }

    /// The number of chunks of the file.
    #[must_use]
    pub fn total_count(&self) -> i32 {
        self.total_count
    }

    /// The bytes of the chunk.
    #[must_use]
    pub fn content(&self) -> &[u8] {
        &self.content
    }

    /// The bytes of the chunk, which the chunk gives away.
    #[must_use]
    pub fn into_content(self) -> Vec<u8> {
        self.content
    }
}

impl<F: Fs> Snapshot<F> {
    /// The directory of the snapshot's files, as Go's `BasePath`.
    pub fn base_path(&self) -> &Path {
        &self.path
    }

    /// Reads the next chunk, or none after the last one, as Go's `Chunk`, `Next` and `Valid`. The
    /// first chunk of a file opens it, and the last closes it.
    ///
    /// # Errors
    ///
    /// [`DbError::Store`]: the file couldn't be opened, read or closed. The chunk is the next one
    /// again.
    pub async fn next(&mut self) -> Result<Option<SnapshotChunk>, DbError> {
        let Some((name, size)) = self.files.front() else {
            return Ok(None);
        };
        let disk = match &mut self.file {
            Some(disk) => disk,
            file => {
                let path = self.path.join(name);
                file.insert(self.fs.open(&path, Access::ReadOnly).await?)
            }
        };
        let offset = self.next_index as u64 * MAX_SNAPSHOT_CHUNK_SIZE;
        let len = size.saturating_sub(offset).min(MAX_SNAPSHOT_CHUNK_SIZE) as usize;
        let mut content = Vec::new();
        if len > 0 {
            let (read, buf) = disk
                .read(ReadBuf::with_len(len), offset, Default::default())
                .await;
            read?;
            content = buf.into_vec();
        }
        let chunk = SnapshotChunk {
            name: name.clone(),
            index: self.next_index,
            total_count: i32::try_from(size.div_ceil(MAX_SNAPSHOT_CHUNK_SIZE).max(1))
                .expect("a file of less than 2 PiB"),
            content,
        };
        if chunk.index + 1 < chunk.total_count {
            self.next_index += 1;
        } else {
            let disk = self.file.take().expect("the file of the chunk is open");
            disk.close().await?;
            self.files.pop_front();
            self.next_index = 0;
        }
        Ok(Some(chunk))
    }

    /// Closes the file being read, and removes the files of the snapshot, as
    /// Go's `Close`. The empty directory stays until the server starts again:
    /// roble's filesystem removes no directory.
    ///
    /// # Errors
    ///
    /// [`DbError::Store`]: the filesystem failed.
    pub async fn close(mut self) -> Result<(), DbError> {
        let closed = match self.file.take() {
            Some(disk) => disk.close().await,
            None => Ok(()),
        };
        let removed = remove_all(&self.fs, &self.path).await;
        closed?;
        Ok(removed?)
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
#[path = "../test/kvstore/snapshot.rs"]
pub mod tests;

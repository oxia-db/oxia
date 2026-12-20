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

use std::fmt;
use std::path::{Component, Path, PathBuf};

use oxia_common::validation::validate_namespace;
use roble::{Disk, Fs, WriteBuf};

use super::factory::{Factory, database_replaced, generation_key, remove_all};
use crate::db::DbError;

/// Writes the files of a snapshot that a leader sends, chunk by chunk, in place
/// of the store of a shard, as Go's `pebbleSnapshotLoader`: the files of a
/// checkpoint of the leader's store, which roble and Pebble both open.
///
/// The store is removed when the loader is created. Once
/// [`complete`](Self::complete), its files and the directory are durable: the
/// leader doesn't send the snapshot again once the follower acknowledged it.
/// [`close`](Self::close) removes what a loader that didn't complete wrote.
pub struct SnapshotLoader<F: Fs> {
    fs: F,
    dir: PathBuf,
    /// The file being written, and the offset of its next chunk.
    file: Option<(F::Disk, u64)>,
    complete: bool,
}

impl<F: Fs> fmt::Debug for SnapshotLoader<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapshotLoader")
            .field("dir", &self.dir)
            .field("writing", &self.file.is_some())
            .field("complete", &self.complete)
            .finish()
    }
}

impl<F: Fs> Factory<F> {
    /// A loader of a snapshot in place of the store of `shard` of
    /// `namespace`, as Go's `NewSnapshotLoader`. It removes the files of the
    /// store, which must be closed: the store is replaced from here on,
    /// whether or not the snapshot completes. roble's filesystem removes no
    /// directory: the empty ones stay.
    ///
    /// # Errors
    ///
    /// - [`DbError::InvalidNamespace`]: `namespace` can't name a directory.
    /// - [`DbError::Store`]: the filesystem failed.
    pub async fn new_snapshot_loader(
        &self,
        namespace: &str,
        shard: i64,
    ) -> Result<SnapshotLoader<F>, DbError> {
        validate_namespace(namespace)?;
        let fs = self.env.fs.clone();
        let dir = self.database_dir(namespace, shard);
        // The store is replaced from here on, whether or not the install
        // completes
        database_replaced(&self.generations, &generation_key(namespace, shard));
        remove_all(&fs, &dir).await?;
        fs.mkdir_all(&dir).await?;
        Ok(SnapshotLoader {
            fs,
            dir,
            file: None,
            complete: false,
        })
    }
}

impl<F: Fs> SnapshotLoader<F> {
    /// Writes `content`, the chunk `index` of `count` of the file `name`, as
    /// Go's `AddChunk`: the first chunk creates the file, and the last syncs
    /// and closes it.
    ///
    /// # Errors
    ///
    /// - [`DbError::InvalidSnapshotFile`]: `name` isn't the name of a file in
    ///   the directory of the store.
    /// - [`DbError::InconsistentSnapshot`]: a file starts before the last one
    ///   ended, or a chunk comes for no file.
    /// - [`DbError::Store`]: the filesystem failed.
    pub async fn add_chunk(
        &mut self,
        name: &str,
        index: i32,
        count: i32,
        content: &[u8],
    ) -> Result<(), DbError> {
        if index == 0 {
            if self.file.is_some() {
                return Err(DbError::InconsistentSnapshot {
                    reason: "previous file not finished",
                });
            }
            if !is_file_name(name) {
                return Err(DbError::InvalidSnapshotFile {
                    name: name.to_owned(),
                });
            }
            let disk = self.fs.create(&self.dir.join(name)).await?;
            self.file = Some((disk, 0));
        }
        let Some((disk, offset)) = &mut self.file else {
            return Err(DbError::InconsistentSnapshot {
                reason: "chunk of no file",
            });
        };
        let (written, _) = disk
            .write(WriteBuf::new(content.to_vec()), *offset, Default::default())
            .await;
        written?;
        *offset += content.len() as u64;
        if index == count - 1 {
            let (disk, _) = self.file.take().expect("a file is being written");
            let synced = disk.sync(Default::default()).await;
            let closed = disk.close().await;
            synced?;
            closed?;
        }
        Ok(())
    }

    /// Makes the names of the files durable, and that of the directory of the
    /// store, which was created again, as Go's `Complete`.
    ///
    /// # Errors
    ///
    /// [`DbError::Store`]: the filesystem failed.
    pub async fn complete(&mut self) -> Result<(), DbError> {
        self.fs.sync_dir(&self.dir).await?;
        let parent = self.dir.parent().unwrap_or(Path::new(""));
        self.fs.sync_dir(parent).await?;
        self.complete = true;
        Ok(())
    }

    /// Ends the loader, as Go's `Close`: unless it completed, it removes the
    /// files it wrote.
    ///
    /// # Errors
    ///
    /// [`DbError::Store`]: the filesystem failed.
    pub async fn close(mut self) -> Result<(), DbError> {
        let file = self.file.take();
        if let Some((disk, _)) = file {
            disk.close().await?;
        }
        if self.complete {
            return Ok(());
        }
        Ok(remove_all(&self.fs, &self.dir).await?)
    }
}

/// Whether `name` is the name of a file in a directory, as the sender of a
/// snapshot names them, as Go checks it: no path, no traversal.
fn is_file_name(name: &str) -> bool {
    let mut components = Path::new(name).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(file)), None) => file == name,
        _ => false,
    }
}

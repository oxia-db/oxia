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

use oxia_key::validation::validate_namespace;
use roble::{Disk, Fs, WriteBuf};

use super::factory::{Factory, database_replaced, generation_key, remove_all};
use crate::DbError;
use crate::kvstore::formats::{
    holds_files, make_db_backup_path, remove_stale_backup, rename_durably,
};

/// Installs a snapshot that a leader sends, chunk by chunk, in place of the
/// store of a shard, as Go's `pebbleSnapshotLoader`: the files of a checkpoint
/// of the leader's store, which roble and Pebble both open.
///
/// Unlike Go's, which removes the store first, it writes the files under
/// `snapshots`, and [`complete`](Self::complete) replaces the store with them:
/// a crash at any point leaves one of the two whole, which the next open of
/// the shard finds (D22, `docs/rust/4-compatibility.md` §2.3). Once it
/// completes, the snapshot is durable: the leader doesn't send it again once
/// the follower acknowledged it. [`close`](Self::close) removes what a loader
/// that didn't complete wrote.
pub struct SnapshotLoader<F: Fs> {
    fs: F,
    /// The directory of the store.
    dir: PathBuf,
    /// Where the files are written.
    staged_dir: PathBuf,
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
    /// `namespace`, as Go's `NewSnapshotLoader`. The store must be closed, and
    /// stay so until the loader is: its generation counts the replacement from
    /// here on, whether or not the snapshot completes.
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
        let staged_dir = self.snapshots_dir(shard).join("install");
        database_replaced(&self.generations, &generation_key(namespace, shard));
        // What an installation that a crash interrupted left
        remove_all(&fs, &staged_dir).await?;
        fs.mkdir_all(&staged_dir).await?;
        // The first store of the namespace makes its directory, which must
        // survive a crash too
        fs.mkdir_all(dir.parent().unwrap_or(Path::new(""))).await?;
        fs.sync_dir(&self.options.data_dir).await?;
        Ok(SnapshotLoader {
            fs,
            dir,
            staged_dir,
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
            let disk = self.fs.create(&self.staged_dir.join(name)).await?;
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

    /// Replaces the store with the files of the snapshot, as Go's `Complete`
    /// makes them durable: the store is moved to its backup, and the files to
    /// its place, before the backup is removed. Each step is durable before
    /// the next one relies on it. If it fails, or stops, the next open of the
    /// shard finds the store or the snapshot, whole.
    ///
    /// # Errors
    ///
    /// - [`DbError::InconsistentSnapshot`]: the last file isn't finished.
    /// - [`DbError::Store`]: the filesystem failed.
    pub async fn complete(&mut self) -> Result<(), DbError> {
        if self.file.is_some() {
            return Err(DbError::InconsistentSnapshot {
                reason: "last file not finished",
            });
        }
        self.fs.sync_dir(&self.staged_dir).await?;
        let backup = make_db_backup_path(&self.dir);
        // With no store in its place, a backup is the store of the shard, and
        // stays until the snapshot is there
        if holds_files(&self.fs, &self.dir).await? {
            remove_stale_backup(&self.fs, &self.dir).await?;
            rename_durably(&self.fs, &self.dir, &backup).await?;
        }
        rename_durably(&self.fs, &self.staged_dir, &self.dir).await?;
        remove_all(&self.fs, &backup).await?;
        self.complete = true;
        Ok(())
    }

    /// Ends the loader, as Go's `Close`: unless it completed, it removes the
    /// files that it wrote.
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
        Ok(remove_all(&self.fs, &self.staged_dir).await?)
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

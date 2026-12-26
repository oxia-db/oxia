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

//! The install of a snapshot in place of a database.

use std::cell::RefCell;
use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::rc::Rc;
use std::{fmt, io};

use roble::{Access, Disk, FileFs, Fs, WriteBuf};

use super::formats::{
    holds_files, make_db_backup_path, remove_stale_backup, rename_durably, sync_rename,
};
use super::{database_replaced, remove_all};
use crate::DbError;

/// The mark of an install that isn't finished, an empty file among those of the
/// snapshot: the log of the shard is still the one of the database that it
/// replaces.
///
/// It has the name of a temporary file of Pebble's, with a number that Pebble
/// gives to none. roble leaves such a file alone, and Pebble removes it as it
/// opens a store. So a Go server that opens the shard first makes the log its
/// own: this server must not remove what the Go server then writes to it.
const INSTALL_MARK: &str = "temporary.000000.dbtmp";

/// Installs a snapshot that a leader sends, chunk by chunk, in place of the
/// database of a shard, as Go's `pebbleSnapshotLoader`: the files of a checkpoint
/// of the leader's, which roble and Pebble both open.
///
/// It writes the files under `snapshots`, beside the database, which can be open
/// meanwhile, and [`complete`](Self::complete) replaces the database with them,
/// once it is closed: a crash at any point leaves one of the two
/// whole, which the next open of the shard finds (D22,
/// `docs/rust/4-compatibility.md` §2.3). Once it completes, the snapshot is
/// durable: the leader doesn't send it again once the follower acknowledged
/// it. [`close`](Self::close) removes what a loader that didn't complete
/// wrote.
///
/// The log of the shard isn't the snapshot's: it goes once the snapshot is in its
/// place, before the shard opens it
/// ([`finish_install`](crate::Factory::finish_install)). So a shard has the two
/// that belong together at any point.
pub struct SnapshotLoader<F: Fs = FileFs> {
    fs: F,
    /// The directory of the database.
    dir: PathBuf,
    /// Where the files are written.
    staged_dir: PathBuf,
    /// Where the replacements of the database are counted, by the key of the shard.
    generations: Rc<RefCell<HashMap<String, u64>>>,
    generation_key: String,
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

impl<F: Fs> SnapshotLoader<F> {
    /// A loader of the database in `dir`, under `data_dir`, which writes the files in
    /// `staged_dir` first, and counts the replacement in `generations`, by `generation_key`.
    pub(crate) async fn new(
        fs: F,
        data_dir: &Path,
        dir: PathBuf,
        staged_dir: PathBuf,
        generations: Rc<RefCell<HashMap<String, u64>>>,
        generation_key: String,
    ) -> Result<Self, DbError> {
        // What an installation that a crash interrupted left
        remove_all(&fs, &staged_dir).await?;
        fs.mkdir_all(&staged_dir).await?;
        // Its name is durable with those of the other files
        let mark = fs.create(&staged_dir.join(INSTALL_MARK)).await?;
        let synced = mark.sync(Default::default()).await;
        mark.close().await?;
        synced?;
        // The first database of the namespace makes its directory, which must
        // survive a crash too
        fs.mkdir_all(dir.parent().unwrap_or(Path::new(""))).await?;
        fs.sync_dir(data_dir).await?;
        Ok(SnapshotLoader {
            fs,
            dir,
            staged_dir,
            generations,
            generation_key,
            file: None,
            complete: false,
        })
    }

    /// Writes `content`, the chunk `index` of `count` of the file `name`, as
    /// Go's `AddChunk`: the first chunk creates the file, and the last syncs
    /// and closes it.
    ///
    /// # Errors
    ///
    /// - [`DbError::InvalidSnapshotFile`]: `name` isn't the name of a file in
    ///   the directory of the database.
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

    /// Ends the files, once their last chunk is there: the snapshot is whole, and
    /// durable, beside the database. Who has to give up what it has for the
    /// snapshot calls it first.
    ///
    /// # Errors
    ///
    /// - [`DbError::InconsistentSnapshot`]: the last file isn't finished.
    /// - [`DbError::Store`]: the filesystem failed.
    pub async fn finish(&mut self) -> Result<(), DbError> {
        if self.file.is_some() {
            return Err(DbError::InconsistentSnapshot {
                reason: "last file not finished",
            });
        }
        self.fs.sync_dir(&self.staged_dir).await?;
        Ok(())
    }

    /// Replaces the database, which must be closed, with the files of the
    /// snapshot, as Go's `Complete` makes them durable: the database is moved to
    /// its backup, and the files to its place, before the backup is removed. Each
    /// step is durable before the next one relies on it. If it fails, or stops,
    /// the next open of the shard finds the database or the snapshot, whole.
    ///
    /// The [generation](crate::Factory::generation) of the database counts the
    /// replacement from here on, whether or not it completes.
    ///
    /// # Errors
    ///
    /// Those of [`finish`](Self::finish), before anything changes, and
    /// [`DbError::Store`]: the filesystem failed.
    pub async fn complete(&mut self) -> Result<(), DbError> {
        self.finish().await?;
        database_replaced(&self.generations, &self.generation_key);
        let backup = make_db_backup_path(&self.dir);
        // With no database in its place, a backup is the one of the shard, and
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

/// Whether the store in `dir` is a snapshot whose install isn't finished: the log
/// beside it isn't its own.
pub(crate) async fn has_install_mark<F: Fs>(fs: &F, dir: &Path) -> roble::Result<bool> {
    match fs.open(&dir.join(INSTALL_MARK), Access::ReadOnly).await {
        Ok(mark) => mark.close().await.map(|()| true),
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Makes sure that the snapshot in `dir` is there for good: the process that moved it
/// from `staged_dir` can have died before it was.
pub(crate) async fn sync_install<F: Fs>(
    fs: &F,
    staged_dir: &Path,
    dir: &Path,
) -> roble::Result<()> {
    match sync_rename(fs, staged_dir, dir).await {
        // A Go server that ran since removed the directory of the snapshots
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        synced => synced,
    }
}

/// Removes the mark of the snapshot in `dir`, once the log beside it is gone. No
/// crash brings it back.
pub(crate) async fn remove_install_mark<F: Fs>(fs: &F, dir: &Path) -> roble::Result<()> {
    fs.remove(&dir.join(INSTALL_MARK)).await?;
    fs.sync_dir(dir).await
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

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

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use compio::fs::{File, OpenOptions};
use roble::{Access, DirEntry, Disk, DiskUsage, FileDisk, FileFs, Fs, ReadBuf, WriteBuf};

#[cfg(test)]
#[path = "test/fs.rs"]
mod tests;

/// What a server that `fails` panics with.
const BUG: &str = "a bug of a change, which a scenario asked for";

/// roble's [`FileFs`], as a server of the cluster runs it, on its machine's
/// disk of compio-sim.
///
/// Under `--cfg compio_sim`, `compio::fs` is the simulated disk of the
/// calling machine, and roble builds on that compio through a workaround
/// (`crates/oxia-test/oxia-sim`), so the calls of [`FileFs`] that go through
/// compio run on the simulated disk as they are: creating, opening, removing, renaming and linking a file,
/// syncing a directory, and every call of a [`FileDisk`]. Those that go
/// around compio, through `std::fs` or libc, would be escapes, which fail the
/// run: listing a directory, its disk usage, creating directories, and the
/// lock of the directory. This filesystem makes those through compio. The
/// lock is compio's lock of an open file, which compio-sim keeps as `flock`
/// does: a second open of a server's directory fails as on a real disk, and
/// the lock goes with the process that holds it.
///
/// A server that opens a store once its `fails` is set panics there, as by a bug of a change of a shard: this ends its
/// slot.
// TODO: remove it with the F of DataServer: https://github.com/mattisonchao/compio-sim/issues/343
#[derive(Clone, Debug, Default)]
pub(crate) struct SimFileFs {
    pub(crate) fails: Arc<AtomicBool>,
}

/// A [`FileDisk`] of [`SimFileFs`], which never opens its file again for a
/// walk: [`FileDisk`] does that through `/proc`, around compio.
#[derive(Debug)]
pub(crate) struct SimFileDisk(FileDisk);

impl Fs for SimFileFs {
    type Disk = SimFileDisk;
    type Lock = File;

    async fn create(&self, path: &Path) -> roble::Result<SimFileDisk> {
        FileFs.create(path).await.map(SimFileDisk)
    }

    async fn open(&self, path: &Path, access: Access) -> roble::Result<SimFileDisk> {
        FileFs.open(path, access).await.map(SimFileDisk)
    }

    async fn remove(&self, path: &Path) -> roble::Result<()> {
        FileFs.remove(path).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> roble::Result<()> {
        FileFs.rename(from, to).await
    }

    // compio-sim's disk links every file, so the copy of `FileFs::link`, for
    // a filesystem without links, never runs
    async fn link(&self, from: &Path, to: &Path) -> roble::Result<()> {
        FileFs.link(from, to).await
    }

    async fn list(&self, dir: &Path) -> roble::Result<Vec<DirEntry>> {
        let mut entries = Vec::new();
        for entry in compio::fs::read_dir(dir).await? {
            if let Some(metadata) = unless_gone(compio::fs::metadata(entry.path()).await)? {
                let size = if metadata.is_dir() { 0 } else { metadata.len() };
                entries.push(DirEntry::new(entry.file_name(), size, metadata.is_dir()));
            }
        }
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }

    async fn mkdir_all(&self, dir: &Path) -> roble::Result<()> {
        Ok(compio::fs::create_dir_all(dir).await?)
    }

    async fn sync_dir(&self, dir: &Path) -> roble::Result<()> {
        FileFs.sync_dir(dir).await
    }

    async fn disk_usage(&self, dir: &Path) -> roble::Result<DiskUsage> {
        let mut used_bytes = 0;
        let mut dirs = vec![dir.to_path_buf()];
        while let Some(dir) = dirs.pop() {
            for entry in compio::fs::read_dir(&dir).await? {
                match unless_gone(compio::fs::metadata(entry.path()).await)? {
                    Some(metadata) if metadata.is_dir() => dirs.push(entry.path()),
                    Some(metadata) => used_bytes += metadata.len(),
                    None => {}
                }
            }
        }
        Ok(DiskUsage::new(used_bytes))
    }

    async fn lock(&self, path: &Path) -> roble::Result<File> {
        assert!(!self.fails.load(Ordering::Relaxed), "{BUG}");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .await?;
        if file.try_lock().await? {
            Ok(file)
        } else {
            Err(roble::Error::Locked)
        }
    }

    async fn unlock(&self, lock: File) -> roble::Result<()> {
        Ok(lock.close().await?)
    }
}

impl Disk for SimFileDisk {
    type Class = ();

    async fn len(&self) -> roble::Result<u64> {
        self.0.len().await
    }

    async fn read(&self, buf: ReadBuf, offset: u64, class: ()) -> (roble::Result<()>, ReadBuf) {
        self.0.read(buf, offset, class).await
    }

    async fn write(&self, buf: WriteBuf, offset: u64, class: ()) -> (roble::Result<()>, WriteBuf) {
        self.0.write(buf, offset, class).await
    }

    fn advise_random(&self) {
        self.0.advise_random();
    }

    async fn sync(&self, class: ()) -> roble::Result<()> {
        self.0.sync(class).await
    }

    async fn sync_data(&self, class: ()) -> roble::Result<()> {
        self.0.sync_data(class).await
    }

    async fn set_len(&self, len: u64) -> roble::Result<()> {
        self.0.set_len(len).await
    }

    async fn close(self) -> roble::Result<()> {
        self.0.close().await
    }
}

/// An entry removed between the listing of its directory and the question
/// about it, as `None`: it is left out of the listing, as [`FileFs`] does.
fn unless_gone<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        result => result.map(Some),
    }
}

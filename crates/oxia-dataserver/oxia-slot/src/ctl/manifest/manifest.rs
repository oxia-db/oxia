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

//! The file: its read, and its replacement.

use std::cell::OnceCell;
use std::io;
use std::path::{Path, PathBuf};

use roble::{Access, Disk, Fs, ReadBuf, WriteBuf};

use super::json::{decode, encode};
use crate::error::SlotError;

/// The name of the file, in the database's directory.
const FILE_NAME: &str = "MANIFEST";

/// The file that a write goes through before it is renamed into place. Go's
/// has a random suffix (`os.CreateTemp`): one name is enough for the one
/// owner, and [`Fs::create`] truncates what a failed write left.
const TEMP_FILE_NAME: &str = ".MANIFEST.tmp";

/// What a call to bind the server to an instance found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Binding {
    /// The server was bound to none: the call bound it.
    Bound,
    /// The server was bound to this instance already.
    AlreadyBound,
}

/// The `MANIFEST` of a data server.
///
/// It has one owner, which binds it, one call at a time, so it takes no lock.
/// Go's is read by the interceptors of every call of the internal port, behind
/// an atomic pointer.
#[derive(Debug)]
pub struct Manifest<F: Fs> {
    fs: F,
    dir: PathBuf,
    /// Empty before a cluster binds the server, where Go has "". It never
    /// changes afterwards.
    instance_id: OnceCell<String>,
}

impl<F: Fs> Manifest<F> {
    /// Opens the `MANIFEST` in `dir`, the database's directory. Without one, it
    /// creates the directory and an unbound `MANIFEST`, as Go's `NewManifest`.
    ///
    /// # Errors
    ///
    /// - [`SlotError::ManifestReadFailed`]: the `MANIFEST` can't be read.
    /// - [`SlotError::ManifestInvalid`]: it isn't the JSON of its document.
    /// - [`SlotError::ManifestWriteFailed`]: there is none, and it can't be created.
    pub async fn open(fs: F, dir: &Path) -> Result<Self, SlotError> {
        let instance_id = match read(&fs, &dir.join(FILE_NAME)).await? {
            Some(instance_id) => instance_id,
            None => {
                write(&fs, dir, None).await?;
                None
            }
        };
        Ok(Manifest {
            fs,
            dir: dir.to_path_buf(),
            instance_id: instance_id.map(OnceCell::from).unwrap_or_default(),
        })
    }

    /// The id of the instance that the server is bound to, or `None` before a
    /// cluster binds it.
    pub fn instance_id(&self) -> Option<&str> {
        self.instance_id.get().map(String::as_str)
    }

    /// Binds the server to the instance `id`, for good: binding it to its own id
    /// again does nothing.
    ///
    /// The caller waits for a call to end before the next one: two at once could
    /// leave another id in the `MANIFEST` than the one that the server has.
    ///
    /// # Errors
    ///
    /// - [`SlotError::InstanceIdEmpty`]: the id is empty.
    /// - [`SlotError::InstanceIdMismatch`]: the server is bound to another instance.
    /// - [`SlotError::ManifestWriteFailed`]: the `MANIFEST` can't be written. The server stays unbound,
    ///   even when only the sync of the directory failed, and the new `MANIFEST` is in place, as
    ///   in Go.
    pub async fn set_instance_id(&self, id: &str) -> Result<Binding, SlotError> {
        if id.is_empty() {
            return Err(SlotError::InstanceIdEmpty);
        }
        match self.instance_id.get() {
            None => {
                write(&self.fs, &self.dir, Some(id)).await?;
                let _ = self.instance_id.set(id.to_owned());
                Ok(Binding::Bound)
            }
            Some(bound) if bound == id => Ok(Binding::AlreadyBound),
            Some(bound) => Err(SlotError::InstanceIdMismatch {
                id: id.to_owned(),
                bound: bound.clone(),
            }),
        }
    }
}

/// The id of the instance in the `MANIFEST` in `dir`, as Go's `ReadInstanceID`
/// reads it: `None` without a `MANIFEST`, which it doesn't create, or before a
/// cluster binds the server.
///
/// # Errors
///
/// - [`SlotError::ManifestReadFailed`]: the `MANIFEST` can't be read.
/// - [`SlotError::ManifestInvalid`]: it isn't the JSON of its document.
pub async fn read_instance_id<F: Fs>(fs: &F, dir: &Path) -> Result<Option<String>, SlotError> {
    Ok(read(fs, &dir.join(FILE_NAME)).await?.flatten())
}

/// The instance id in the `MANIFEST` at `path`, or `None` if there is no file.
async fn read<F: Fs>(fs: &F, path: &Path) -> Result<Option<Option<String>>, SlotError> {
    let read_error = |source| SlotError::ManifestReadFailed {
        path: path.to_path_buf(),
        source,
    };
    let disk = match fs.open(path, Access::ReadOnly).await {
        Ok(disk) => disk,
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(read_error(e)),
    };
    let json = read_all(&disk).await;
    // Go's os.ReadFile doesn't look at the close of a file it read either
    let _ = disk.close().await;
    let instance_id =
        decode(&json.map_err(read_error)?).map_err(|source| SlotError::ManifestInvalid {
            path: path.to_path_buf(),
            source,
        })?;
    Ok(Some(instance_id))
}

async fn read_all<D: Disk>(disk: &D) -> roble::Result<Vec<u8>> {
    let len = disk.len().await?;
    let (read, buf) = disk
        .read(ReadBuf::with_len(len as usize), 0, D::Class::default())
        .await;
    read?;
    Ok(buf.into_vec())
}

/// Replaces the `MANIFEST` in `dir` with the one of `instance_id`.
async fn write<F: Fs>(fs: &F, dir: &Path, instance_id: Option<&str>) -> Result<(), SlotError> {
    let path = dir.join(FILE_NAME);
    replace(fs, dir, &path, encode(instance_id))
        .await
        .map_err(|source| SlotError::ManifestWriteFailed { path, source })
}

/// Replaces the file at `path`, in `dir`, with `bytes`, as Go's
/// `WriteJSONToFile` does: it creates the directory, writes the bytes to a
/// temporary file and syncs it, renames it into place, and syncs the directory.
/// A failure before the rename leaves the file as it was, and removes the
/// temporary file. It returns the first error, where Go joins those of the
/// close and of the removal to it.
async fn replace<F: Fs>(fs: &F, dir: &Path, path: &Path, bytes: Vec<u8>) -> roble::Result<()> {
    fs.mkdir_all(dir).await?;
    let temp = dir.join(TEMP_FILE_NAME);
    let disk = fs.create(&temp).await?;
    let (written, _) = disk
        .write(WriteBuf::new(bytes), 0, Default::default())
        .await;
    let synced = match written {
        Ok(()) => disk.sync(Default::default()).await,
        Err(e) => Err(e),
    };
    let closed = disk.close().await;
    let renamed = match synced.and(closed) {
        Ok(()) => fs.rename(&temp, path).await,
        Err(e) => Err(e),
    };
    if let Err(e) = renamed {
        let _ = fs.remove(&temp).await;
        return Err(e);
    }
    fs.sync_dir(dir).await
}

#[cfg(test)]
#[path = "../../test/ctl/manifest/manifest.rs"]
mod tests;

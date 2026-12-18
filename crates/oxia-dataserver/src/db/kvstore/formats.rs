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

//! The marker of a store's key encoding, from `kv_pebble_formats.go`: a file
//! in the store's directory that names the encoding of its keys, which the
//! store opens with when the caller doesn't ask for one.
//!
//! Go converts a store to the encoding asked for, and a store without a marker
//! from the encoding before the markers. Neither is ported yet: a conversion
//! swaps the store's directory for a new one, and roble's filesystem doesn't
//! rename or remove a directory. A store without a marker is refused for good:
//! roble can't read that encoding, and an upgrade to the Rust server starts
//! from 0.15 or later, whose Go server converted the store when it opened it
//! (D20, `docs/rust/4-compatibility.md` §2.1).
//!
//! A conversion moves the store's directory to a backup, then the converted
//! store into its place, then removes the backup. A store with a backup is
//! refused until the Go server opens it again, which puts the backup back, or
//! removes it once the converted store is in place: a new store opened here in
//! the meantime would be one that Go then removes the backup for.

use std::io;
use std::path::{Path, PathBuf};

use oxia_common::compare::Encoder;
use roble::{Access, Disk, Fs, ReadBuf, WriteBuf};

use super::DbError;

/// The file of the marker, in the store's directory.
pub(super) const MARKER_FILE_NAME: &str = "oxia-key-encoding-format";

/// Chooses the key encoding of the store in `dir`, `key_sorting` or else the
/// one of its marker, and marks the store with it: a new store, and a store
/// whose marker names no encoding, which takes `key_sorting`. It refuses a
/// store with a backup before it creates anything.
pub(super) async fn prepare<F: Fs>(
    fs: &F,
    dir: &Path,
    key_sorting: Option<Encoder>,
) -> Result<Encoder, DbError> {
    let open_error = |source| DbError::Open {
        dir: dir.to_path_buf(),
        source,
    };
    let backup = backup_dir(dir);
    if holds_files(fs, &backup).await.map_err(open_error)? {
        return Err(DbError::UnfinishedConversion {
            dir: dir.to_path_buf(),
            backup,
        });
    }
    let marker = read_marker(fs, dir).await.map_err(open_error)?;
    // None without a marker, and Some(None) with one that names no encoding
    let found = marker.as_deref().map(|name| Encoder::from_name(name).ok());
    let encoder = match (key_sorting, found) {
        (Some(encoder), _) => encoder,
        (None, None) => Encoder::Hierarchical,
        (None, Some(Some(encoder))) => encoder,
        (None, Some(None)) => {
            return Err(DbError::UnknownKeyEncoding {
                dir: dir.to_path_buf(),
                name: marker.unwrap_or_default(),
            });
        }
    };
    match found {
        Some(Some(found)) if found != encoder => {
            return Err(DbError::OtherKeyEncoding {
                dir: dir.to_path_buf(),
                found,
                wanted: encoder,
            });
        }
        None if holds_files(fs, dir).await.map_err(open_error)? => {
            return Err(DbError::LegacyEncoding {
                dir: dir.to_path_buf(),
            });
        }
        _ => {}
    }
    create_marker(fs, dir, encoder, marker.as_deref())
        .await
        .map_err(open_error)?;
    Ok(encoder)
}

/// The key encoding that the marker of the store in `dir` names, as Go's
/// `getKeyEncoder` without a key sorting: the hierarchical one without a
/// marker, as the stores before the markers have.
pub(super) async fn key_encoder<F: Fs>(fs: &F, dir: &Path) -> Result<Encoder, DbError> {
    let Some(name) = read_marker(fs, dir).await? else {
        return Ok(Encoder::Hierarchical);
    };
    Encoder::from_name(&name).map_err(|_| DbError::UnknownKeyEncoding {
        dir: dir.to_path_buf(),
        name,
    })
}

/// The directory that a conversion of the Go server moves the store in `dir`
/// to, as `makeDbBackupPath` names it.
fn backup_dir(dir: &Path) -> PathBuf {
    let mut backup = dir.as_os_str().to_owned();
    backup.push("-backup");
    PathBuf::from(backup)
}

/// The name in the marker of the store in `dir`, or `None` if it has none.
async fn read_marker<F: Fs>(fs: &F, dir: &Path) -> roble::Result<Option<String>> {
    let disk = match fs.open(&dir.join(MARKER_FILE_NAME), Access::ReadOnly).await {
        Ok(disk) => disk,
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let read = read_all(&disk).await;
    let closed = disk.close().await;
    let name = read?;
    closed?;
    Ok(Some(String::from_utf8_lossy(&name).into_owned()))
}

async fn read_all<D: Disk>(disk: &D) -> roble::Result<Vec<u8>> {
    let len = disk.len().await?;
    let (read, buf) = disk
        .read(ReadBuf::with_len(len as usize), 0, D::Class::default())
        .await;
    read?;
    Ok(buf.into_vec())
}

/// Whether the directory `dir` holds anything, which it doesn't if it doesn't
/// exist.
pub(super) async fn holds_files<F: Fs>(fs: &F, dir: &Path) -> roble::Result<bool> {
    match fs.list(dir).await {
        Ok(entries) => Ok(!entries.is_empty()),
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Marks the store in `dir` with `encoder`, unless `marker`, the name in its
/// marker, already does.
async fn create_marker<F: Fs>(
    fs: &F,
    dir: &Path,
    encoder: Encoder,
    marker: Option<&str>,
) -> roble::Result<()> {
    if marker == Some(encoder.name()) {
        return Ok(());
    }
    fs.mkdir_all(dir).await?;
    // Synced, unlike Go's: a crash could otherwise leave the marker empty, and
    // a store with an empty marker only opens with a key sorting
    let disk = fs.create(&dir.join(MARKER_FILE_NAME)).await?;
    let name = WriteBuf::new(encoder.name().as_bytes().to_vec());
    let (written, _) = disk.write(name, 0, Default::default()).await;
    let synced = match written {
        Ok(()) => disk.sync(Default::default()).await,
        Err(e) => Err(e),
    };
    let closed = disk.close().await;
    synced?;
    closed
}

#[cfg(test)]
mod tests;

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

//! The key encoding of a store, from `kv_pebble_formats.go`: the marker, a
//! file in the store's directory that names the encoding of its keys, which
//! the store opens with.
//!
//! A store without a marker is in the encoding before the markers, which Go
//! converts and roble can't read: it is refused. An upgrade to the Rust server
//! starts from 0.15 or later, whose Go server converted the store when it
//! opened it (D20).

use std::io;
use std::path::Path;

use oxia_key::compare::Encoder;
use roble::{Access, Disk, Fs, ReadBuf, WriteBuf};

use crate::DbError;

/// The file of the marker, in the store's directory.
pub(super) const MARKER_FILE_NAME: &str = "oxia-key-encoding-format";

/// The key encoding of the store in `dir`: the one that its marker names, or else, for a
/// new store, `key_sorting`, which is the hierarchical one by default.
pub(super) async fn key_encoder<F: Fs>(
    fs: &F,
    dir: &Path,
    key_sorting: Option<Encoder>,
) -> Result<Encoder, DbError> {
    let failed = |source| DbError::Open {
        dir: dir.to_path_buf(),
        source,
    };
    let marker = read_marker(fs, dir).await.map_err(failed)?;
    let Some(name) = marker else {
        if holds_files(fs, dir).await.map_err(failed)? {
            return Err(DbError::LegacyEncoding {
                dir: dir.to_path_buf(),
            });
        }
        return Ok(key_sorting.unwrap_or(Encoder::Hierarchical));
    };
    Encoder::from_name(&name).map_err(|_| DbError::UnknownKeyEncoding {
        dir: dir.to_path_buf(),
        name,
    })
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
/// exist: Go's `pathExists`, for a directory that roble's filesystem can only
/// empty.
pub(super) async fn holds_files<F: Fs>(fs: &F, dir: &Path) -> roble::Result<bool> {
    match fs.list(dir).await {
        Ok(entries) => Ok(!entries.is_empty()),
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Marks the store in `dir` with `encoder`, unless its marker already names
/// it.
pub(super) async fn create_marker<F: Fs>(
    fs: &F,
    dir: &Path,
    encoder: Encoder,
) -> roble::Result<()> {
    fs.mkdir_all(dir).await?;
    // Leave an up-to-date marker alone: rewriting it truncates it
    if read_marker(fs, dir).await?.as_deref() == Some(encoder.name()) {
        return Ok(());
    }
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
#[path = "../test/kvstore/formats.rs"]
pub mod tests;

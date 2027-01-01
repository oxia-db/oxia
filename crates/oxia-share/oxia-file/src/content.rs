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

//! The content of a file, read and replaced whole, from Go's `common/commonio`.

use std::ffi::OsString;
use std::io;
use std::path::Path;

use roble::{Access, Disk, Fs, ReadBuf, WriteBuf};

#[cfg(test)]
#[path = "test/content.rs"]
mod tests;

/// The bytes of the file at `path`, or `None` if there is no file.
///
/// # Errors
///
/// If the file can't be read.
pub async fn read_file<F: Fs>(fs: &F, path: &Path) -> roble::Result<Option<Vec<u8>>> {
    let disk = match fs.open(path, Access::ReadOnly).await {
        Ok(disk) => disk,
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let bytes = read_all(&disk).await;
    // Go's os.ReadFile doesn't look at the close of a file it read either
    let _ = disk.close().await;
    bytes.map(Some)
}

async fn read_all<D: Disk>(disk: &D) -> roble::Result<Vec<u8>> {
    let len = disk.len().await?;
    let (read, buf) = disk
        .read(ReadBuf::with_len(len as usize), 0, D::Class::default())
        .await;
    read?;
    Ok(buf.into_vec())
}

/// Replaces the file at `path` with `bytes`, as Go's `WriteJSONToFile` does: it
/// creates the directory, writes the bytes to a temporary file and syncs it,
/// renames it into place, and syncs the directory.
///
/// It is for one writer at a time per file: the temporary file of `name` is
/// always `.name.tmp`, beside it, where Go's has a random suffix
/// (`os.CreateTemp`). So a write truncates what one that a crash cut left.
///
/// It doesn't make the name of a directory that it creates durable, nor does Go: a
/// power loss can take the directory, with the file.
///
/// # Errors
///
/// The first error, where Go joins those of the close and of the removal to it. A
/// failure before the rename leaves the file as it was, and removes the temporary
/// file. Once only the sync of the directory failed, the new file is in place, and
/// a crash can still bring the old one back. A `path` that names no file is refused.
pub async fn replace_file<F: Fs>(fs: &F, path: &Path, bytes: Vec<u8>) -> roble::Result<()> {
    let (Some(dir), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(io::Error::from(io::ErrorKind::InvalidInput).into());
    };
    let mut temp = OsString::from(".");
    temp.push(name);
    temp.push(".tmp");
    let temp = dir.join(temp);

    fs.mkdir_all(dir).await?;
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

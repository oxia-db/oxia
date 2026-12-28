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

//! The removal of a store, which a crash can stop anywhere.

use std::io;
use std::path::Path;

use roble::{Access, Disk, Fs};

#[cfg(test)]
#[path = "../test/kvstore/delete.rs"]
mod tests;

/// The mark of a store that is being removed, an empty file among those of the store: without it, what a process that
/// died left would be a store that lacks files, which never opens again, and so can't be removed either.
///
/// It has the name of a temporary file of Pebble's, with a number that Pebble gives to none, as the mark of an install
/// that isn't finished.
const DELETE_MARK: &str = "temporary.000001.dbtmp";

/// Marks the store in `dir` as one that is being removed: from here on, it doesn't open again.
pub(super) async fn mark_deleted<F: Fs>(fs: &F, dir: &Path) -> roble::Result<()> {
    let mark = fs.create(&dir.join(DELETE_MARK)).await?;
    mark.close().await?;
    fs.sync_dir(dir).await
}

/// Removes the files of the store in `dir`, which is closed, if it is [marked](mark_deleted), and the mark once no crash
/// brings any of them back.
pub(super) async fn finish_delete<F: Fs>(fs: &F, dir: &Path) -> roble::Result<()> {
    let mark = dir.join(DELETE_MARK);
    match fs.open(&mark, Access::ReadOnly).await {
        Ok(found) => found.close().await?,
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    }
    for entry in fs.list(dir).await? {
        if entry.name != Path::new(DELETE_MARK) {
            fs.remove(&dir.join(&entry.name)).await?;
        }
    }
    fs.sync_dir(dir).await?;
    fs.remove(&mark).await?;
    fs.sync_dir(dir).await
}

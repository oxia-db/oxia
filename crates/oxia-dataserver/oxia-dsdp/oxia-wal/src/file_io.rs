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

//! The reads and writes of the log's files through roble's filesystem, and
//! the errors of its operations.

use std::io;
use std::path::Path;

use roble::{Disk, Fs, ReadBuf, WriteBuf};

use super::WalError;

/// `buf`, `len` bytes long, to read into: it keeps its capacity.
pub(super) fn read_buf(mut buf: Vec<u8>, len: u32) -> ReadBuf {
    buf.clear();
    buf.resize(len as usize, 0);
    ReadBuf::from_vec(buf)
}

/// `len` bytes of `disk` from `offset`, in a new buffer.
pub(super) async fn read_exact<D: Disk>(disk: &D, offset: u64, len: u32) -> roble::Result<Vec<u8>> {
    let (result, buf) = disk
        .read(read_buf(Vec::new(), len), offset, Default::default())
        .await;
    result.map(|()| buf.into_vec())
}

/// The whole of the file of `disk`.
pub(super) async fn read_file<D: Disk>(disk: &D) -> roble::Result<Vec<u8>> {
    let len = disk.len().await?;
    read_exact(disk, 0, len as u32).await
}

/// Creates the file `path`, holding `bytes`, without syncing it.
pub(super) async fn write_file<F: Fs>(fs: &F, path: &Path, bytes: Vec<u8>) -> roble::Result<()> {
    let disk = fs.create(path).await?;
    let (written, _) = disk
        .write(WriteBuf::new(bytes), 0, Default::default())
        .await;
    let closed = disk.close().await;
    written?;
    closed
}

/// The error of an operation of the filesystem on `path`, while doing what
/// `context` says.
pub(super) fn io_error<'a>(
    context: &'static str,
    path: &'a Path,
) -> impl FnOnce(roble::Error) -> WalError + 'a {
    move |source| WalError::io(context, path, source)
}

pub(super) fn is_not_found(e: &roble::Error) -> bool {
    matches!(e, roble::Error::Io(e) if e.kind() == io::ErrorKind::NotFound)
}

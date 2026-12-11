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

//! What the two kinds of segment share, as `segment_config.go` and the helpers
//! of `readonly_segment.go` are in Go: where a segment's files are, which
//! format it is in, and the reads of its records and of its index through the
//! filesystem.

use std::io;
use std::mem;
use std::path::{Path, PathBuf};

use roble::{Access, Disk, Fs, ReadBuf, WriteBuf};

use super::Error;
use super::codec::{self, Codec, Record, Recovery, RecoveryError};

/// How much of a segment's file the recovery reads at once: a segment is
/// 64 MiB, of which its records usually fill a part, and the Go log maps it
/// rather than reading it.
pub(super) const SCAN_CHUNK: usize = 1 << 20;

/// A segment's files and format.
#[derive(Clone, Debug)]
pub(super) struct SegmentConfig {
    pub(super) codec: Codec,
    /// Whether the segment's file was there.
    pub(super) exists: bool,
    pub(super) txn_path: PathBuf,
    pub(super) idx_path: PathBuf,
    /// The entry of the segment's first record, which names its files.
    pub(super) base_offset: i64,
}

impl SegmentConfig {
    /// The segment of `base_offset` in `base_path`, in the format of its file,
    /// looked for newest format first, or in the latest one when it has none
    /// yet.
    pub(super) async fn new<F: Fs>(
        fs: &F,
        base_path: &Path,
        base_offset: i64,
    ) -> Result<Self, Error> {
        let base = segment_path(base_path, base_offset);
        let files = match fs.list(base_path).await {
            Ok(files) => files,
            Err(e) if is_not_found(&e) => Vec::new(),
            Err(e) => return Err(Error::io("failed to look for segment file", base_path, e)),
        };
        let name = base_offset.to_string();
        let found = Codec::SUPPORTED.into_iter().find(|codec| {
            let file = format!("{name}{}", codec.txn_extension());
            files.iter().any(|entry| entry.name == Path::new(&file))
        });
        Ok(match found {
            Some(codec) => Self::with(&base, codec, true, base_offset),
            None => Self::with(&base, Codec::LATEST, false, base_offset),
        })
    }

    fn with(base: &Path, codec: Codec, exists: bool, base_offset: i64) -> Self {
        SegmentConfig {
            codec,
            exists,
            txn_path: with_extension(base, codec.txn_extension()),
            idx_path: with_extension(base, codec.idx_extension()),
            base_offset,
        }
    }

    /// The directory of the segment's files.
    pub(super) fn dir(&self) -> &Path {
        self.txn_path.parent().unwrap_or(Path::new(""))
    }

    /// The record of entry `offset`, `len` bytes at `position`, read from
    /// `disk` into `buf`, after checking it.
    pub(super) async fn read_at<'b, D: Disk>(
        &self,
        disk: &D,
        position: u32,
        len: u32,
        offset: i64,
        buf: &'b mut Vec<u8>,
    ) -> Result<Record<'b>, Error> {
        let read = mem::take(buf);
        let (result, read) = disk
            .read(read_buf(read, len), u64::from(position), Default::default())
            .await;
        *buf = read.into_vec();
        result.map_err(io_error("failed to read segment file", &self.txn_path))?;
        self.check_record(buf, offset)
    }

    /// Where the record of entry `offset` is in the segment, and how long it
    /// is, from `index`, the positions of the records, and `end`, where the
    /// last one ends. A record ends where the next one starts: an index that
    /// says otherwise is corrupted, and the check of the record fails.
    pub(super) fn span(&self, index: &[u8], end: u32, offset: i64) -> (u32, u32) {
        let i = (offset - self.base_offset) as usize;
        let position = position_at(index, i);
        let next = if (i + 1) * 4 < index.len() {
            position_at(index, i + 1)
        } else {
            end
        };
        let len = if next > position {
            next - position
        } else {
            self.codec.header_size()
        };
        (position, len)
    }

    /// The record of entry `offset`, which `buf` holds from its start.
    pub(super) fn check_record<'b>(&self, buf: &'b [u8], offset: i64) -> Result<Record<'b>, Error> {
        self.codec
            .read_record(buf, 0)
            .map_err(|error| Error::Record {
                path: self.txn_path.clone(),
                offset,
                error,
            })
    }

    /// Checks that `offset` is an entry from the first one to `last`.
    pub(super) fn check_offset(&self, offset: i64, last: i64) -> Result<(), Error> {
        if offset < self.base_offset || offset > last {
            return Err(Error::OffsetOutOfRange {
                offset,
                first: self.base_offset,
                last,
            });
        }
        Ok(())
    }

    /// How many bytes of the file, `file_len` bytes long, there are from
    /// `position`, where the record of entry `offset` starts. A read of the
    /// record goes no further, as the mapping bounds the reads of the Go
    /// segment: a corrupted length, in the index or in the record's header,
    /// doesn't size the buffer, and the check of the record finds it cut
    /// short.
    ///
    /// # Errors
    ///
    /// - [`Error::Record`]: the record's header runs past the file.
    pub(super) fn available(
        &self,
        position: u32,
        file_len: u64,
        offset: i64,
    ) -> Result<u32, Error> {
        let available = file_len.saturating_sub(u64::from(position));
        let header_size = u64::from(self.codec.header_size());
        if available < header_size {
            return Err(Error::Record {
                path: self.txn_path.clone(),
                offset,
                error: codec::Error::Overflow {
                    end: header_size,
                    len: available,
                },
            });
        }
        // A segment's positions are within a u32
        Ok(available.min(u64::from(u32::MAX)) as u32)
    }

    /// Rebuilds the index of the segment in `disk`, `len` bytes long, into
    /// `index`, as [`Codec::recover_index`] does, reading the file
    /// [`SCAN_CHUNK`] at a time until the records end.
    pub(super) async fn recover_index<D: Disk>(
        &self,
        disk: &D,
        len: u64,
        commit_offset: Option<i64>,
        index: &mut Vec<u8>,
    ) -> Result<Recovery, Error> {
        let header_size = u64::from(self.codec.header_size());
        let mut window = Vec::new();
        let mut window_start = 0u64;
        let mut recovery = Recovery {
            last_crc: 0,
            end: 0,
            last_entry_offset: self.base_offset - 1,
            discarded: None,
        };
        let stop = loop {
            let start = u64::from(recovery.end);
            if start + header_size > len {
                break None;
            }
            // Within the window, which is at most a segment
            let relative = (start - window_start) as u32;
            match self.codec.read_record(&window, relative) {
                Ok(record) => {
                    index.extend_from_slice(&recovery.end.to_be_bytes());
                    let end = start + header_size + record.payload.len() as u64;
                    recovery.end = u32::try_from(end).expect("a segment is at most 4 GiB");
                    recovery.last_crc = record.payload_crc;
                    recovery.last_entry_offset += 1;
                }
                Err(codec::Error::Overflow { end, .. })
                    if window_start + (window.len() as u64) < len =>
                {
                    // The record goes on past the window: read on, from
                    // the record
                    window.drain(..relative as usize);
                    window_start = start;
                    let needed = end - u64::from(relative);
                    let want = needed.max(window.len() as u64 + SCAN_CHUNK as u64);
                    let want = want.min(len - window_start);
                    let from = window_start + window.len() as u64;
                    let more = read_exact(disk, from, (want - window.len() as u64) as u32)
                        .await
                        .map_err(io_error("failed to read segment file", &self.txn_path))?;
                    window.extend_from_slice(&more);
                }
                Err(codec::Error::EmptyPayload) => break None,
                Err(error) => break Some(error),
            }
        };
        if let Some(error) = stop
            && self.codec == Codec::V2
        {
            let entry_offset = recovery.last_entry_offset + 1;
            if !commit_offset.is_some_and(|commit_offset| entry_offset > commit_offset) {
                return Err(Error::Recovery {
                    path: self.txn_path.clone(),
                    error: RecoveryError {
                        entry_offset,
                        error,
                    },
                });
            }
            recovery.discarded = Some(error);
        }
        Ok(recovery)
    }

    /// The positions of the records, from the segment's index file, or `None`
    /// when the file is missing or corrupted, and the index is to be rebuilt.
    pub(super) async fn read_index<F: Fs>(&self, fs: &F) -> Result<Option<Vec<u8>>, Error> {
        let error = io_error("failed to decode segment index file", &self.idx_path);
        let disk = match fs.open(&self.idx_path, Access::ReadOnly).await {
            Ok(disk) => disk,
            Err(e) if is_not_found(&e) => return Ok(None),
            Err(e) => return Err(error(e)),
        };
        let file = read_file(&disk).await;
        let closed = disk.close().await;
        let file = file.map_err(error)?;
        closed.map_err(io_error(
            "failed to close segment index file",
            &self.idx_path,
        ))?;
        Ok(self.codec.decode_index(&file).ok().map(<[u8]>::to_vec))
    }

    /// Writes the segment's index file, holding `index`, without syncing it:
    /// a missing or stale index is rebuilt from the segment.
    pub(super) async fn write_index<F: Fs>(&self, fs: &F, index: &[u8]) -> Result<(), Error> {
        let mut file = Vec::with_capacity(index.len() + self.codec.index_header_size() as usize);
        self.codec.encode_index(index, &mut file);
        write_file(fs, &self.idx_path, file)
            .await
            .map_err(io_error("failed to write index file", &self.idx_path))
    }

    /// Removes the segment's files, index first, those that are there, and
    /// syncs their directory (D22).
    pub(super) async fn remove_files<F: Fs>(&self, fs: &F) -> Result<(), Error> {
        for path in [&self.idx_path, &self.txn_path] {
            match fs.remove(path).await {
                Ok(()) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Err(io_error("failed to remove segment file", path)(e)),
            }
        }
        fs.sync_dir(self.dir())
            .await
            .map_err(io_error("failed to sync the wal directory", self.dir()))
    }
}

/// The path of the segment of `base_offset`, without its extension.
pub(super) fn segment_path(base_path: &Path, base_offset: i64) -> PathBuf {
    base_path.join(base_offset.to_string())
}

fn with_extension(base: &Path, extension: &str) -> PathBuf {
    let mut path = base.as_os_str().to_owned();
    path.push(extension);
    PathBuf::from(path)
}

/// The position in the segment of its record `i`, as `fileOffset` in Go.
fn position_at(index: &[u8], i: usize) -> u32 {
    let mut bytes = [0; 4];
    bytes.copy_from_slice(&index[i * 4..i * 4 + 4]);
    u32::from_be_bytes(bytes)
}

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
async fn read_file<D: Disk>(disk: &D) -> roble::Result<Vec<u8>> {
    let len = disk.len().await?;
    read_exact(disk, 0, len as u32).await
}

/// Creates the file `path`, holding `bytes`, without syncing it.
async fn write_file<F: Fs>(fs: &F, path: &Path, bytes: Vec<u8>) -> roble::Result<()> {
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
) -> impl FnOnce(roble::Error) -> Error + 'a {
    move |source| Error::io(context, path, source)
}

pub(super) fn is_not_found(e: &roble::Error) -> bool {
    matches!(e, roble::Error::Io(e) if e.kind() == io::ErrorKind::NotFound)
}

#[cfg(test)]
pub(super) mod tests;

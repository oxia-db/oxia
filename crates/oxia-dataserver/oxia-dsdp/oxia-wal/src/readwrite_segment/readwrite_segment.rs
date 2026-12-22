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

use std::cell::RefCell;
use std::path::Path;
use std::task::Waker;

use roble::{Access, Disk, Fs};

use crate::WalError;
use crate::codec::Record;
use crate::file_io::{io_error, is_not_found};
use crate::segment_config::SegmentConfig;

/// The segment that the log appends to.
///
/// The Go segment copies an entry into the mapping of its file, and syncs the
/// mapping. This one keeps the records that it hasn't written yet in memory,
/// its tail, and [`flush`](Self::flush) writes them to the file at their
/// position, and syncs it. A page fault would stop the core's event loop: no
/// read or write of the file happens but through the filesystem.
///
/// Appends and reads go on while a flush writes and syncs, and see the records
/// it writes in the tail until it has written them. One flush runs at a time,
/// for everything appended before it began.
///
/// Its file is the Go segment's, byte for byte: 64 MiB and one byte, sparse,
/// with the records from its start and zeros after them.
#[derive(Debug)]
pub struct ReadWriteSegment<F: Fs> {
    pub(super) fs: F,
    pub(super) config: SegmentConfig,
    pub(super) disk: F::Disk,
    pub(super) segment_size: u32,
    pub(super) state: RefCell<State>,
}

/// A segment's state, which no borrow holds across an await.
#[derive(Debug)]
pub(super) struct State {
    pub(super) last_offset: i64,
    /// The CRC of the last record, which the next one chains after.
    pub(super) last_crc: u32,
    /// The position of each record.
    pub(super) index: Vec<u8>,
    /// Where the last record ends, and the next one goes.
    pub(super) end: u32,
    /// Where the records in the file end: the tail holds those after.
    pub(super) written_end: u32,
    /// Where the records in the file may end: the next flush, or the close,
    /// zeroes from `end` up to it.
    pub(super) write_high: u32,
    /// The records from `written_end` to `end`.
    pub(super) tail: Vec<u8>,
    /// The buffer of a flush's write, kept for the next one.
    pub(super) write_buf: Vec<u8>,
    /// Whether the file may have writes that no sync covers.
    pub(super) dirty: bool,
    /// Whether the file and its name may not be durable: from the open until
    /// the first sync.
    pub(super) pending_file_sync: bool,
    /// Whether a flush, or a truncation, is running.
    pub(super) flushing: bool,
    /// The flushes waiting for the one that runs.
    pub(super) flush_waiters: Vec<Waker>,
}

impl<F: Fs> ReadWriteSegment<F> {
    /// Opens the segment of `base_offset` in `base_path`, of `segment_size`
    /// bytes, creating it, and the directory, when they aren't there.
    ///
    /// The records of a segment that is there are recovered, as the Go
    /// segment does, with `commit_offset` deciding what a corrupted or cut
    /// record means ([`Codec::recover_index`]): what the recovery discards is
    /// zeroed in the file, and synced, before anything is appended. The CRC of
    /// a segment with no record is `last_crc`, which its first record chains
    /// after.
    ///
    /// The file isn't synced here: [`sync_file_if_needed`] does it before the
    /// first entries are acknowledged, whether this open created the file or
    /// an earlier one did, which may have closed it before any sync.
    ///
    /// [`Codec::recover_index`]: crate::codec::Codec::recover_index
    /// [`sync_file_if_needed`]: Self::sync_file_if_needed
    pub async fn open(
        fs: F,
        base_path: &Path,
        base_offset: i64,
        segment_size: u32,
        last_crc: u32,
        commit_offset: Option<i64>,
    ) -> Result<Self, WalError> {
        fs.mkdir_all(base_path)
            .await
            .map_err(io_error("failed to create wal directory", base_path))?;
        let config = SegmentConfig::try_new(&fs, base_path, base_offset).await?;
        let disk = open_or_create(&fs, &config.txn_path)
            .await
            .map_err(io_error("failed to open segment file", &config.txn_path))?;
        let mut segment = ReadWriteSegment {
            fs,
            config,
            disk,
            segment_size,
            state: RefCell::new(State {
                last_offset: base_offset - 1,
                last_crc,
                index: Vec::new(),
                end: 0,
                written_end: 0,
                write_high: 0,
                tail: Vec::new(),
                write_buf: Vec::new(),
                dirty: false,
                pending_file_sync: false,
                flushing: false,
                flush_waiters: Vec::new(),
            }),
        };
        // The file isn't left behind open
        match segment.recover(commit_offset).await {
            Ok(()) => Ok(segment),
            Err(e) => {
                let _ = segment.disk.close().await;
                Err(e)
            }
        }
    }

    /// The entry of the segment's first record.
    pub fn base_offset(&self) -> i64 {
        self.config.base_offset
    }

    /// The entry of the segment's last record, or the one before its first
    /// when it has none.
    pub fn last_offset(&self) -> i64 {
        self.state.borrow().last_offset
    }

    /// The CRC of the last record, which the next one chains after.
    pub fn last_crc(&self) -> u32 {
        self.state.borrow().last_crc
    }

    /// Whether an entry of `len` bytes fits in the segment.
    pub fn has_space(&self, len: usize) -> bool {
        self.state
            .borrow()
            .has_space(self.config.codec.header_size(), self.segment_size, len)
    }

    /// Appends the entry `offset`, which is the one after the last, in the
    /// segment's tail. It is in the file once a [`flush`](Self::flush) has
    /// written it, and durable once that flush has synced it.
    ///
    /// # Errors
    ///
    /// - [`WalError::EmptyPayload`]: `payload` is empty.
    /// - [`WalError::SegmentFull`]: `payload` doesn't fit.
    /// - [`WalError::InvalidNextOffset`]: `offset` isn't after the last entry.
    pub fn append(&self, offset: i64, payload: &[u8]) -> Result<(), WalError> {
        let codec = self.config.codec;
        let mut state = self.state.borrow_mut();
        if payload.is_empty() {
            return Err(WalError::EmptyPayload);
        }
        if !state.has_space(codec.header_size(), self.segment_size, payload.len()) {
            return Err(WalError::SegmentFull {
                size: payload.len(),
            });
        }
        if offset != state.last_offset + 1 {
            return Err(WalError::InvalidNextOffset {
                offset,
                expected: state.last_offset + 1,
            });
        }
        let State {
            last_crc,
            index,
            end,
            tail,
            ..
        } = &mut *state;
        index.extend_from_slice(&end.to_be_bytes());
        *last_crc = codec.append_record(tail, *last_crc, payload);
        *end += codec.header_size() + payload.len() as u32;
        state.last_offset = offset;
        Ok(())
    }

    /// The record of entry `offset`, in `buf`, from the tail or from the file.
    /// Once `buf` is large enough, it allocates nothing.
    ///
    /// # Errors
    ///
    /// - [`WalError::OffsetOutOfRange`]: the entry isn't in the segment.
    /// - [`WalError::Record`]: its record is corrupted.
    /// - [`WalError::Io`]: the file couldn't be read.
    pub async fn read<'b>(
        &self,
        offset: i64,
        buf: &'b mut Vec<u8>,
    ) -> Result<Record<'b>, WalError> {
        let (position, len) = {
            let state = self.state.borrow();
            self.config.check_offset(offset, state.last_offset)?;
            let (position, len) = self.config.span(&state.index, state.end, offset);
            if position >= state.written_end {
                let start = (position - state.written_end) as usize;
                buf.clear();
                buf.extend_from_slice(&state.tail[start..start + len as usize]);
                drop(state);
                return self.config.check_record(buf, offset);
            }
            (position, len)
        };
        self.config
            .read_at(&self.disk, position, len, offset, buf)
            .await
    }
}

impl State {
    pub(super) fn has_writes(&self) -> bool {
        !self.tail.is_empty() || self.write_high > self.end
    }

    fn has_space(&self, header_size: u32, segment_size: u32, len: usize) -> bool {
        u64::from(self.end) + u64::from(header_size) + len as u64 <= u64::from(segment_size)
    }
}

async fn open_or_create<F: Fs>(fs: &F, path: &Path) -> roble::Result<F::Disk> {
    match fs.open(path, Access::ReadWrite).await {
        Err(e) if is_not_found(&e) => fs.create(path).await,
        opened => opened,
    }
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
#[path = "../test/readwrite_segment/readwrite_segment.rs"]
pub mod tests;

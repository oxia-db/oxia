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

//! The segment that the log appends to, as `readwrite_segment.go` is in Go,
//! without mapping its file (`docs/rust/4-compatibility.md` §2.2).

use std::cell::RefCell;
use std::future::poll_fn;
use std::mem;
use std::path::Path;
use std::task::{Poll, Waker};

use roble::{Access, Disk, Fs, WriteBuf};

use super::WalError;
use super::codec::Record;
use super::file_io::{io_error, is_not_found, read_exact};
use super::segment_config::{SCAN_CHUNK, SegmentConfig};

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
    fs: F,
    config: SegmentConfig,
    disk: F::Disk,
    segment_size: u32,
    state: RefCell<State>,
}

/// A segment's state, which no borrow holds across an await.
#[derive(Debug)]
struct State {
    last_offset: i64,
    /// The CRC of the last record, which the next one chains after.
    last_crc: u32,
    /// The position of each record.
    index: Vec<u8>,
    /// Where the last record ends, and the next one goes.
    end: u32,
    /// Where the records in the file end: the tail holds those after.
    written_end: u32,
    /// Where the records in the file may end: the next flush, or the close,
    /// zeroes from `end` up to it.
    write_high: u32,
    /// The records from `written_end` to `end`.
    tail: Vec<u8>,
    /// The buffer of a flush's write, kept for the next one.
    write_buf: Vec<u8>,
    /// Whether the file may have writes that no sync covers.
    dirty: bool,
    /// Whether the file and its name may not be durable: from the open until
    /// the first sync.
    pending_file_sync: bool,
    /// Whether a flush, or a truncation, is running.
    flushing: bool,
    /// The flushes waiting for the one that runs.
    flush_waiters: Vec<Waker>,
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
    /// [`Codec::recover_index`]: super::codec::Codec::recover_index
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

    async fn recover(&mut self, commit_offset: Option<i64>) -> Result<(), WalError> {
        let path = &self.config.txn_path;
        let full = u64::from(self.segment_size) + 1;
        let len = self
            .disk
            .len()
            .await
            .map_err(io_error("failed to stat segment file", path))?;
        // Grown sparse, as Go grows it by writing one byte past the segment
        let extended = len < full;
        if extended {
            self.disk
                .set_len(full)
                .await
                .map_err(io_error("failed to extend segment file", path))?;
        }
        self.state.get_mut().pending_file_sync = true;
        let len = len.max(full);

        // An index next to a segment reopened for writes is of what the
        // segment held, and goes stale with the first append: it is removed,
        // so that a crash before the close that writes it again doesn't leave
        // it next to newer records
        if self.config.exists {
            match self.fs.remove(&self.config.idx_path).await {
                Ok(()) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => {
                    let error = io_error(
                        "failed to remove stale segment index file",
                        &self.config.idx_path,
                    );
                    return Err(error(e));
                }
            }
        }

        let mut index = Vec::new();
        let recovery = self
            .config
            .recover_index(&self.disk, len, commit_offset, &mut index)
            .await?;
        if let Some(error) = &recovery.discarded {
            tracing::warn!(
                entry_id = recovery.last_entry_offset + 1,
                error = %error,
                "discard the corrupted uncommitted data."
            );
        }
        let state = self.state.get_mut();
        if !index.is_empty() {
            state.last_crc = recovery.last_crc;
        }
        state.index = index;
        state.end = recovery.end;
        state.written_end = recovery.end;
        state.write_high = recovery.end;
        state.last_offset = recovery.last_entry_offset;
        if self.zero_discarded_tail(len).await? {
            self.state.get_mut().dirty = true;
            self.flush().await?;
        }
        Ok(())
    }

    /// Zeroes what the recovery left after the records it recovered, when it
    /// stopped at a record that it didn't accept: the bytes of that record,
    /// and the whole records after it, are still in the file, and a later
    /// recovery would read them back as entries once new appends end where one
    /// of them starts. Returns whether it wrote anything.
    ///
    /// When the header after the last record is zero, the recovery reached the
    /// end of the records: records after a header that never reached the disk
    /// would go unnoticed, but finding them takes reading the whole segment
    /// at each open. Only the non-zero bytes are written, so that the pages
    /// that never held a record stay out of the sparse file.
    async fn zero_discarded_tail(&self, len: u64) -> Result<bool, WalError> {
        let path = &self.config.txn_path;
        let read = |offset, len| async move {
            read_exact(&self.disk, offset, len)
                .await
                .map_err(io_error("failed to read segment file", path))
        };
        let start = u64::from(self.state.borrow().end);
        let header = (u64::from(self.config.codec.header_size())).min(len - start);
        if read(start, header as u32).await?.iter().all(|&b| b == 0) {
            return Ok(false);
        }
        tracing::warn!(
            path = %path.display(),
            last_entry_offset = self.state.borrow().last_offset,
            file_offset = start,
            "Zeroing the discarded data past the last recovered entry of the wal segment."
        );
        let mut chunk_start = start;
        while chunk_start < len {
            let chunk_len = (len - chunk_start).min(SCAN_CHUNK as u64);
            let chunk = read(chunk_start, chunk_len as u32).await?;
            if let (Some(first), Some(last)) = (
                chunk.iter().position(|&b| b != 0),
                chunk.iter().rposition(|&b| b != 0),
            ) {
                let zeros = vec![0; last + 1 - first];
                let (written, _) = self
                    .disk
                    .write(
                        WriteBuf::new(zeros),
                        chunk_start + first as u64,
                        Default::default(),
                    )
                    .await;
                written.map_err(io_error(
                    "failed to zero the discarded tail of segment file",
                    path,
                ))?;
            }
            chunk_start += chunk_len;
        }
        Ok(true)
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

    /// Writes the records that the file doesn't have yet, and syncs it: the
    /// entries appended before it began are durable once it returns. A flush
    /// that starts while one runs waits for it, and then flushes what is left.
    ///
    /// A record that a crash cuts short was never acknowledged: the recovery
    /// discards it.
    ///
    /// # Errors
    ///
    /// [`WalError::Io`]: the write or the sync failed. The records stay in memory
    /// until a sync succeeds, and the next flush writes them again before it
    /// syncs: after a failed sync, Linux may have marked the pages it couldn't
    /// write as clean, so a sync alone would succeed with the records not on
    /// the disk. Go's segment only syncs its mapping again, so its sync can
    /// succeed with the records lost.
    pub async fn flush(&self) -> Result<(), WalError> {
        let _turn = self.flush_turn().await;
        self.flush_locked().await
    }

    /// Writes the records that the file doesn't have yet, without syncing it,
    /// as the Go segment leaves its mapping's pages to the kernel: the log
    /// does this when it doesn't sync. A later [`flush`] syncs them.
    ///
    /// # Errors
    ///
    /// [`WalError::Io`]: the write failed. The records stay in memory, and the
    /// next write or flush writes them again.
    ///
    /// [`flush`]: Self::flush
    pub async fn write(&self) -> Result<(), WalError> {
        let _turn = self.flush_turn().await;
        if !self.state.borrow().has_writes() {
            return Ok(());
        }
        let (from, to) = self.write_locked().await?;
        self.forget_written(from, to);
        Ok(())
    }

    async fn flush_locked(&self) -> Result<(), WalError> {
        {
            let state = self.state.borrow();
            if !state.has_writes() && !state.dirty {
                return Ok(());
            }
        }
        let (from, to) = self.write_locked().await?;
        self.disk
            .sync_data(Default::default())
            .await
            .map_err(io_error(
                "failed to sync segment file",
                &self.config.txn_path,
            ))?;
        self.forget_written(from, to);
        self.state.borrow_mut().dirty = false;
        Ok(())
    }

    async fn write_locked(&self) -> Result<(u32, u32), WalError> {
        let path = &self.config.txn_path;
        let (buf, from, to, zero_to) = {
            let mut state = self.state.borrow_mut();
            let mut buf = mem::take(&mut state.write_buf);
            buf.clear();
            buf.extend_from_slice(&state.tail);
            let (from, to) = (state.written_end, state.end);
            let zero_to = state.write_high.max(to);
            state.write_high = zero_to;
            (buf, from, to, zero_to)
        };
        if !buf.is_empty() {
            self.state.borrow_mut().dirty = true;
            let (written, buf) = self
                .disk
                .write(WriteBuf::new(buf), u64::from(from), Default::default())
                .await;
            self.state.borrow_mut().write_buf = buf.into_vec();
            written.map_err(io_error("failed to write segment file", path))?;
        } else {
            self.state.borrow_mut().write_buf = buf;
        }
        if zero_to > to {
            self.state.borrow_mut().dirty = true;
            let zeros = vec![0; (zero_to - to) as usize];
            let (written, _) = self
                .disk
                .write(WriteBuf::new(zeros), u64::from(to), Default::default())
                .await;
            written.map_err(io_error("failed to zero segment file", path))?;
        }
        Ok((from, to))
    }

    fn forget_written(&self, from: u32, to: u32) {
        let mut state = self.state.borrow_mut();
        state.tail.drain(..(to - from) as usize);
        state.written_end = to;
        state.write_high = to;
    }

    /// Syncs the file once after it was opened, in full as the Go segment's
    /// fsync does, and its directory, so that its size and its name are durable
    /// (D22). The log calls it before it acknowledges the first entries of the
    /// segment: creating the segment happens on the path of an append, and
    /// doesn't wait for the syncs. It syncs a segment that it finds whole too,
    /// where Go's syncs only one it grew: an earlier open may have created it,
    /// and closed it before any sync, which leaves its name not durable.
    pub async fn sync_file_if_needed(&self) -> Result<(), WalError> {
        if !self.state.borrow().pending_file_sync {
            return Ok(());
        }
        let path = &self.config.txn_path;
        self.disk
            .sync(Default::default())
            .await
            .map_err(io_error("failed to sync segment file", path))?;
        let dir = self.config.dir();
        self.fs
            .sync_dir(dir)
            .await
            .map_err(io_error("failed to sync the wal directory", dir))?;
        self.state.borrow_mut().pending_file_sync = false;
        Ok(())
    }

    /// Drops the entries after `last_safe_offset`: their records are zeroed
    /// in the file, and the next append chains after the CRC of the record of
    /// `last_safe_offset`. Then flushes. It waits for a flush that runs.
    ///
    /// The caller doesn't append or read while it runs, as Go's log holds its
    /// lock across a truncation: an append that it overlaps would be dropped,
    /// though it returned, and a read could find the zeroed records.
    ///
    /// # Errors
    ///
    /// - [`WalError::OffsetOutOfRange`]: `last_safe_offset` isn't in the segment.
    /// - [`WalError::Record`]: its record is corrupted.
    /// - [`WalError::Io`]: the zeroing or its sync failed. The entries are dropped
    ///   all the same, and the next flush zeroes their records again.
    pub async fn truncate(&self, last_safe_offset: i64) -> Result<(), WalError> {
        let _turn = self.flush_turn().await;
        self.config
            .check_offset(last_safe_offset, self.last_offset())?;
        let mut buf = Vec::new();
        let record = self.read(last_safe_offset, &mut buf).await?;
        let (crc, len) = (record.payload_crc, record.payload.len() as u32);
        let (position, _) = {
            let state = self.state.borrow();
            self.config.span(&state.index, state.end, last_safe_offset)
        };
        let new_end = position + self.config.codec.header_size() + len;

        {
            let mut state = self.state.borrow_mut();
            let written_end = state.written_end;
            if new_end >= written_end {
                state.tail.truncate((new_end - written_end) as usize);
            } else {
                state.tail.clear();
                state.written_end = new_end;
            }
            let entries = (last_safe_offset - self.config.base_offset + 1) as usize;
            state.index.truncate(entries * 4);
            state.end = new_end;
            state.last_offset = last_safe_offset;
            state.last_crc = crc;
        }
        self.flush_locked().await
    }

    /// Writes what the file doesn't have yet, without syncing it, as the Go
    /// segment leaves its mapping's pages to the kernel, then the index file,
    /// and closes the file. That includes the zeroes of a truncation whose
    /// flush failed, so its entries don't come back on the next open.
    pub async fn close(self) -> Result<(), WalError> {
        let path = &self.config.txn_path;
        let mut state = self.state.into_inner();
        if state.write_high > state.end {
            let len = state.tail.len() + (state.write_high - state.end) as usize;
            state.tail.resize(len, 0);
        }
        let mut result = write_and_close(self.disk, state.tail, state.written_end)
            .await
            .map_err(io_error("failed to write segment file", path));
        if !state.index.is_empty() {
            result = result.and(self.config.write_index(&self.fs, &state.index).await);
        }
        result
    }

    /// Closes the segment, and removes its files.
    pub async fn delete(self) -> Result<(), WalError> {
        let fs = self.fs.clone();
        let config = self.config.clone();
        let closed = self.close().await;
        closed.and(config.remove_files(&fs).await)
    }

    /// Waits for the flush that runs, and takes its turn: one runs at a time.
    async fn flush_turn(&self) -> FlushTurn<'_> {
        poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            if state.flushing {
                state.flush_waiters.push(cx.waker().clone());
                Poll::Pending
            } else {
                state.flushing = true;
                Poll::Ready(())
            }
        })
        .await;
        FlushTurn(&self.state)
    }
}

impl State {
    fn has_writes(&self) -> bool {
        !self.tail.is_empty() || self.write_high > self.end
    }

    fn has_space(&self, header_size: u32, segment_size: u32, len: usize) -> bool {
        u64::from(self.end) + u64::from(header_size) + len as u64 <= u64::from(segment_size)
    }
}

/// The turn of a flush, which wakes the next one when it ends, dropped or not.
struct FlushTurn<'a>(&'a RefCell<State>);

impl Drop for FlushTurn<'_> {
    fn drop(&mut self) {
        let waiters = {
            let mut state = self.0.borrow_mut();
            state.flushing = false;
            mem::take(&mut state.flush_waiters)
        };
        waiters.into_iter().for_each(Waker::wake);
    }
}

/// Writes `tail` at `position`, if it holds anything, and closes `disk`.
async fn write_and_close<D: Disk>(disk: D, tail: Vec<u8>, position: u32) -> roble::Result<()> {
    let written = if tail.is_empty() {
        Ok(())
    } else {
        let (written, _) = disk
            .write(WriteBuf::new(tail), u64::from(position), Default::default())
            .await;
        written
    };
    let closed = disk.close().await;
    written?;
    closed
}

async fn open_or_create<F: Fs>(fs: &F, path: &Path) -> roble::Result<F::Disk> {
    match fs.open(path, Access::ReadWrite).await {
        Err(e) if is_not_found(&e) => fs.create(path).await,
        opened => opened,
    }
}

#[cfg(test)]
mod tests;

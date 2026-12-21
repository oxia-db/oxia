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

//! A segment that the log no longer appends to, as `readonly_segment.go` is in
//! Go, read through the filesystem where Go maps it.

use std::path::Path;

use roble::{Access, Disk, Fs};

use super::WalError;
use super::codec::Record;
use super::file_io::{io_error, read_exact};
use super::segment_config::SegmentConfig;

/// A segment that the log no longer appends to: its records, found through
/// its index file, each read from the file when it is asked for.
#[derive(Debug)]
pub struct ReadOnlySegment<F: Fs> {
    fs: F,
    config: SegmentConfig,
    disk: F::Disk,
    /// The position of each record.
    index: Vec<u8>,
    /// Where the last record ends.
    end: u32,
    /// The length of the file, which bounds the reads of its records, as the
    /// mapping bounds the Go segment's.
    file_len: u64,
    last_offset: i64,
    last_crc: u32,
}

impl<F: Fs> ReadOnlySegment<F> {
    /// Opens the segment of `base_offset` in `base_path`.
    ///
    /// Its index file gives the positions of its records. When the file is
    /// missing or corrupted, as a crash between the rollover of a segment and
    /// its close leaves it, the index is rebuilt from the segment, and written
    /// again: a failure to write it leaves the next open to rebuild it again.
    ///
    /// # Errors
    ///
    /// - [`WalError::EmptySegment`]: the segment holds no record. The log
    ///   discards such a segment at its end: a crash lost its records before
    ///   they were synced, and acknowledged.
    /// - [`WalError::Recovery`]: the rebuilt index found a corrupted record.
    /// - [`WalError::Record`]: the last record is corrupted.
    pub async fn open(fs: F, base_path: &Path, base_offset: i64) -> Result<Self, WalError> {
        let config = SegmentConfig::try_new(&fs, base_path, base_offset).await?;
        let disk = fs
            .open(&config.txn_path, Access::ReadOnly)
            .await
            .map_err(io_error(
                "failed to open segment txn file",
                &config.txn_path,
            ))?;
        match Self::load(&fs, &config, &disk).await {
            Ok((index, end, file_len, last_offset, last_crc)) => Ok(ReadOnlySegment {
                fs,
                config,
                disk,
                index,
                end,
                file_len,
                last_offset,
                last_crc,
            }),
            Err(e) => {
                let _ = disk.close().await;
                Err(e)
            }
        }
    }

    async fn load(
        fs: &F,
        config: &SegmentConfig,
        disk: &F::Disk,
    ) -> Result<(Vec<u8>, u32, u64, i64, u32), WalError> {
        let path = &config.txn_path;
        let file_len = disk
            .len()
            .await
            .map_err(io_error("failed to stat segment txn file", path))?;
        let index = match config.read_index(fs).await? {
            Some(index) => index,
            None => {
                let idx_path = config.idx_path.display();
                tracing::warn!(
                    path = %idx_path,
                    "The segment index file is missing or corrupted and the index is being rebuilt."
                );
                let mut index = Vec::new();
                if let Err(e) = config.recover_index(disk, file_len, None, &mut index).await {
                    tracing::error!(path = %idx_path, "The segment index file rebuild failed.");
                    return Err(e);
                }
                if !index.is_empty() {
                    tracing::info!(path = %idx_path, "The segment index file has been rebuilt.");
                    // Rebuilt again at the next open when it can't be written
                    if config.write_index(fs, &index).await.is_err() {
                        tracing::warn!(
                            path = %idx_path,
                            "write recovered segment index failed. it can continue work but will \
                             retry writing after restart."
                        );
                    }
                }
                index
            }
        };
        if index.is_empty() {
            return Err(WalError::EmptySegment { path: path.clone() });
        }
        let last_offset = config.base_offset + (index.len() / 4) as i64 - 1;

        // The last record, whose end the index doesn't hold, and whose CRC
        // the next segment's first record chains after
        let header_size = config.codec.header_size();
        let (position, _) = config.span(&index, 0, last_offset);
        let available = config.available(position, file_len, last_offset)?;
        let header = read_exact(disk, u64::from(position), header_size)
            .await
            .map_err(io_error("failed to read segment txn file", path))?;
        let size = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
        let len = header_size.saturating_add(size).min(available);
        let mut buf = Vec::new();
        let record = config
            .read_at(disk, position, len, last_offset, &mut buf)
            .await?;
        let last_crc = record.payload_crc;
        Ok((index, position + len, file_len, last_offset, last_crc))
    }

    /// The entry of the segment's first record.
    pub fn base_offset(&self) -> i64 {
        self.config.base_offset
    }

    /// The entry of the segment's last record.
    pub fn last_offset(&self) -> i64 {
        self.last_offset
    }

    /// The CRC of the last record, which the next segment's first record
    /// chains after.
    pub fn last_crc(&self) -> u32 {
        self.last_crc
    }

    /// The record of entry `offset`, read from the file into `buf`. Once
    /// `buf` is large enough, it allocates nothing.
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
        self.config.check_offset(offset, self.last_offset)?;
        let (position, len) = self.config.span(&self.index, self.end, offset);
        let len = len.min(self.config.available(position, self.file_len, offset)?);
        self.config
            .read_at(&self.disk, position, len, offset, buf)
            .await
    }

    /// Closes the file.
    pub async fn close(self) -> Result<(), WalError> {
        self.disk.close().await.map_err(io_error(
            "failed to close segment txn file",
            &self.config.txn_path,
        ))
    }

    /// Closes the segment, and removes its files, index first.
    pub async fn delete(self) -> Result<(), WalError> {
        let fs = self.fs.clone();
        let config = self.config.clone();
        let closed = self.close().await;
        closed.and(config.remove_files(&fs).await)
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
#[path = "test/readonly_segment.rs"]
pub mod tests;

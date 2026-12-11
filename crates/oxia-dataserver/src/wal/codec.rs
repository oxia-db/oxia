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

//! The format of the log's segments and of their indexes, as
//! `oxiad/dataserver/wal/codec` is in Go (`docs/rust/4-compatibility.md`
//! §2.2).
//!
//! A segment holds its records one after the other from its start, and the
//! rest of it is zeros, so a record of length zero is where they end. Its index
//! holds the position of each record in the segment. Every integer is 32 bits,
//! big-endian, and so are the positions: a buffer is at most 4 GiB, and a
//! segment 64 MiB.
//!
//! The codec does no I/O. It reads the caller's buffers, and a record borrows
//! its payload from the segment's buffer, where Go copies it. It appends what
//! it writes to the caller's vectors, which the caller reuses (D39).

use std::fmt;

use oxia_common::crc::Checksum;

/// The format of a segment and of its index, which their files' extensions
/// name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Codec {
    /// `.txn` and `.idx`, the older format. A record is its length and its
    /// payload. The index is the positions of the records.
    V1,
    /// `.txnx` and `.idxx`. A record is its length, the CRC of the previous
    /// record, its own CRC, and its payload. The index is the CRC of the
    /// positions, then the positions.
    V2,
}

impl Codec {
    /// The format of a new segment.
    pub const LATEST: Self = Self::V2;

    /// The formats that a segment may be in, newest first, the order in which
    /// to look for its file: a segment stays in the format it was created in.
    pub const SUPPORTED: [Self; 2] = [Self::V2, Self::V1];

    /// The extension of a segment's file.
    pub fn txn_extension(self) -> &'static str {
        match self {
            Self::V1 => ".txn",
            Self::V2 => ".txnx",
        }
    }

    /// The extension of an index's file.
    pub fn idx_extension(self) -> &'static str {
        match self {
            Self::V1 => ".idx",
            Self::V2 => ".idxx",
        }
    }

    /// The size of a record's header, before its payload.
    pub fn header_size(self) -> u32 {
        match self {
            Self::V1 => 4,
            Self::V2 => 12,
        }
    }

    /// The size of an index file's header, before the positions.
    pub fn index_header_size(self) -> u32 {
        match self {
            Self::V1 => 0,
            Self::V2 => 4,
        }
    }

    /// Reads the record at `offset` in `buf`, after checking that it is within
    /// `buf`, and in V2 that its CRC is the one of its payload, chained after
    /// the previous record's.
    ///
    /// # Errors
    ///
    /// - [`Error::Overflow`]: the header or the payload runs past the end of
    ///   `buf`.
    /// - [`Error::EmptyPayload`]: the length is zero, where the records end.
    /// - [`Error::Corrupted`]: the CRC doesn't match.
    pub fn read_record(self, buf: &[u8], offset: u32) -> Result<Record<'_>, Error> {
        let len = buf.len() as u64;
        let header_end = u64::from(offset) + u64::from(self.header_size());
        if header_end > len {
            return Err(Error::Overflow {
                end: header_end,
                len,
            });
        }
        let start = offset as usize;
        let size = read_u32(buf, start);
        if size == 0 {
            return Err(Error::EmptyPayload);
        }
        let end = header_end + u64::from(size);
        if end > len {
            return Err(Error::Overflow { end, len });
        }
        // Both within buf, so within usize
        let payload = &buf[header_end as usize..end as usize];
        let (previous_crc, payload_crc) = match self {
            Self::V1 => (0, 0),
            Self::V2 => {
                let previous_crc = read_u32(buf, start + 4);
                let payload_crc = read_u32(buf, start + 8);
                let computed = Checksum(previous_crc).update(payload).value();
                if computed != payload_crc {
                    return Err(Error::Corrupted {
                        stored: payload_crc,
                        computed,
                    });
                }
                (previous_crc, payload_crc)
            }
        };
        Ok(Record {
            payload,
            previous_crc,
            payload_crc,
        })
    }

    /// Appends to `dst` the record of `payload`, chained after the record
    /// whose CRC is `previous_crc`, and returns its CRC, which the next record
    /// chains after. A V1 record has no CRC: it ignores `previous_crc`, and
    /// returns 0.
    ///
    /// The payload isn't empty, since a record of length zero is where the
    /// records end, and fits in a segment: the log checks both.
    pub fn append_record(self, dst: &mut Vec<u8>, previous_crc: u32, payload: &[u8]) -> u32 {
        let size = u32::try_from(payload.len()).expect("a payload fits in a segment");
        dst.extend_from_slice(&size.to_be_bytes());
        let payload_crc = match self {
            Self::V1 => 0,
            Self::V2 => {
                let payload_crc = Checksum(previous_crc).update(payload).value();
                dst.extend_from_slice(&previous_crc.to_be_bytes());
                dst.extend_from_slice(&payload_crc.to_be_bytes());
                payload_crc
            }
        };
        dst.extend_from_slice(payload);
        payload_crc
    }

    /// Reads the records of `buf` from `offset`, where the entry
    /// `base_entry_offset` is, until they end, and appends the position of each
    /// to `index`.
    ///
    /// The records end at a length of zero, or where a header no longer fits
    /// in `buf`. A V2 record that runs past the end of `buf`, or whose CRC
    /// doesn't match, is a write cut short when its entry is above
    /// `commit_offset`: it was never acknowledged, and the recovery stops
    /// there, discarding it with everything after it. V1 records have no CRC,
    /// and any such record ends them.
    ///
    /// # Errors
    ///
    /// A [`RecoveryError`] when a V2 record that may have been acknowledged is
    /// cut short or corrupted: its entry is at or below `commit_offset`, or
    /// there is no commit offset.
    pub fn recover_index(
        self,
        buf: &[u8],
        offset: u32,
        base_entry_offset: i64,
        commit_offset: Option<i64>,
        index: &mut Vec<u8>,
    ) -> Result<Recovery, RecoveryError> {
        let len = buf.len() as u64;
        let header_size = u64::from(self.header_size());
        let mut recovery = Recovery {
            last_crc: 0,
            end: offset,
            last_entry_offset: base_entry_offset - 1,
            discarded: None,
        };
        let stop = loop {
            let start = u64::from(recovery.end);
            if start + header_size > len {
                break None;
            }
            match self.read_record(buf, recovery.end) {
                Ok(record) => {
                    index.extend_from_slice(&recovery.end.to_be_bytes());
                    let end = start + header_size + record.payload.len() as u64;
                    recovery.end = u32::try_from(end).expect("a buffer is at most 4 GiB");
                    recovery.last_crc = record.payload_crc;
                    recovery.last_entry_offset += 1;
                }
                Err(Error::EmptyPayload) => break None,
                Err(error) => break Some(error),
            }
        };
        if let Some(error) = stop
            && self == Self::V2
        {
            let entry_offset = recovery.last_entry_offset + 1;
            if !commit_offset.is_some_and(|commit_offset| entry_offset > commit_offset) {
                return Err(RecoveryError {
                    entry_offset,
                    error,
                });
            }
            recovery.discarded = Some(error);
        }
        Ok(recovery)
    }

    /// Appends to `dst` the index file of `index`, the positions of a
    /// segment's records.
    pub fn encode_index(self, index: &[u8], dst: &mut Vec<u8>) {
        if self == Self::V2 {
            dst.extend_from_slice(&Checksum(0).update(index).value().to_be_bytes());
        }
        dst.extend_from_slice(index);
    }

    /// The positions of a segment's records, in its index file `file`, after
    /// checking it.
    ///
    /// # Errors
    ///
    /// - [`Error::EmptyIndex`]: the file holds no position.
    /// - [`Error::Corrupted`]: in V2, the CRC doesn't match the positions.
    pub fn decode_index(self, file: &[u8]) -> Result<&[u8], Error> {
        let header_size = self.index_header_size() as usize;
        if file.len() <= header_size {
            return Err(Error::EmptyIndex { len: file.len() });
        }
        let (header, index) = file.split_at(header_size);
        if self == Self::V2 {
            let stored = read_u32(header, 0);
            let computed = Checksum(0).update(index).value();
            if computed != stored {
                return Err(Error::Corrupted { stored, computed });
            }
        }
        Ok(index)
    }
}

/// A record of a segment, with its payload in the segment's buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record<'a> {
    /// The payload, a log entry.
    pub payload: &'a [u8],
    /// The CRC of the previous record, which this record's CRC chains after,
    /// or 0 in V1.
    pub previous_crc: u32,
    /// The CRC of this record, or 0 in V1.
    pub payload_crc: u32,
}

/// Where [`Codec::recover_index`] stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Recovery {
    /// The CRC of the last record recovered, which the next record chains
    /// after, or 0 when there is none, and in V1.
    pub last_crc: u32,
    /// The position after the last record recovered, where the next one goes.
    pub end: u32,
    /// The entry of the last record recovered, or the one before the first
    /// entry when there is none.
    pub last_entry_offset: i64,
    /// What was wrong with the V2 record at `end`, which the recovery
    /// discarded with everything after it, for the log to report.
    pub discarded: Option<Error>,
}

/// What is wrong with a record, or with an index file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    /// The record, or its header, ends at `end`, past the end of the buffer,
    /// at `len`: the record is cut short, or its length is corrupted.
    Overflow {
        /// Where the record, or its header, ends.
        end: u64,
        /// The length of the buffer.
        len: u64,
    },
    /// The record's length is zero, which is where the records end.
    EmptyPayload,
    /// The CRC stored doesn't match the one computed from the bytes it
    /// covers.
    Corrupted {
        /// The CRC stored.
        stored: u32,
        /// The CRC of the bytes.
        computed: u32,
    },
    /// The index file holds no position.
    EmptyIndex {
        /// The length of the file.
        len: usize,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Overflow { end, len } => write!(
                f,
                "offset overflow: the record ends at {end}, past the end of the buffer at {len}"
            ),
            Self::EmptyPayload => f.write_str("empty payload"),
            Self::Corrupted { stored, computed } => write!(
                f,
                "data corrupted: stored CRC {stored:#010x}, computed {computed:#010x}"
            ),
            Self::EmptyIndex { len } => write!(
                f,
                "data corrupted: an index file of {len} bytes has no entries"
            ),
        }
    }
}

impl std::error::Error for Error {}

/// A V2 record that [`Codec::recover_index`] can't discard, since its entry
/// may have been acknowledged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecoveryError {
    /// The entry of the record.
    pub entry_offset: i64,
    /// What is wrong with the record.
    pub error: Error,
}

impl fmt::Display for RecoveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "entry {}: {}", self.entry_offset, self.error)
    }
}

impl std::error::Error for RecoveryError {}

/// The big-endian integer at `offset` in `buf`, as Go's `ReadInt`.
fn read_u32(buf: &[u8], offset: usize) -> u32 {
    let mut bytes = [0; 4];
    bytes.copy_from_slice(&buf[offset..offset + 4]);
    u32::from_be_bytes(bytes)
}

#[cfg(test)]
pub(super) mod tests;

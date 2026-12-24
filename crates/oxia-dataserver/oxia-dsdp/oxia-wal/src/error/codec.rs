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

//! What is wrong with a record, or with an index file.

/// What is wrong with a record, or with an index file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CodecError {
    /// The record, or its header, ends at `end`, past the end of the buffer,
    /// at `len`: the record is cut short, or its length is corrupted.
    #[error("offset overflow: the record ends at {end}, past the end of the buffer at {len}")]
    Overflow {
        /// Where the record, or its header, ends.
        end: u64,
        /// The length of the buffer.
        len: u64,
    },
    /// The record's length is zero, which is where the records end.
    #[error("empty payload")]
    EmptyPayload,
    /// The CRC stored doesn't match the one computed from the bytes it
    /// covers.
    #[error("data corrupted: stored CRC {stored:#010x}, computed {computed:#010x}")]
    Corrupted {
        /// The CRC stored.
        stored: u32,
        /// The CRC of the bytes.
        computed: u32,
    },
    /// The index file holds no position.
    #[error("data corrupted: an index file of {len} bytes has no entries")]
    EmptyIndex {
        /// The length of the file.
        len: usize,
    },
}

/// A V2 record that [`Codec::recover_index`](crate::codec::Codec::recover_index) can't discard, since its entry
/// may have been acknowledged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("entry {entry_offset}: {error}")]
pub struct RecoveryError {
    /// The entry of the record.
    pub entry_offset: i64,
    /// What is wrong with the record.
    pub error: CodecError,
}

#[cfg(test)]
#[path = "../test/error/codec.rs"]
mod tests;

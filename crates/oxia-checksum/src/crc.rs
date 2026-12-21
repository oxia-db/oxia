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

//! The checksum of the log's records and of the database's batches: CRC-32C,
//! the Castagnoli CRC, stored masked as Pebble stores its own
//! (`internal/crc`).

use crc_fast::CrcAlgorithm::Crc32Iscsi;
use crc_fast::Digest;

/// What [`Checksum::value`] adds to the rotated CRC.
pub const MAGIC_NUMBER: u32 = 0xa282_ead8;

/// A CRC-32C over the bytes seen so far, as Go's `crc.Checksum`. A record of
/// the log stores the [`value`](Self::value) of its checksum, and the next
/// record's checksum starts from that value, as it is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Checksum(pub u32);

impl Checksum {
    /// The checksum continued over `data`. Updating with two slices in turn
    /// gives the checksum of the two together, as Go's `crc32.Update` does.
    #[must_use]
    pub fn update(self, data: &[u8]) -> Self {
        // crc32.Update takes and returns the CRC, whose complement is the
        // register that crc-fast starts from
        let mut digest = Digest::new_with_init_state(Crc32Iscsi, u64::from(!self.0));
        digest.update(data);
        Self(digest.finalize() as u32)
    }

    /// Whether the checksum is zero, as it is before any byte.
    #[must_use]
    pub fn is_zero(self) -> bool {
        self.0 == 0
    }

    /// The value to store: the CRC rotated, and offset by [`MAGIC_NUMBER`].
    /// LevelDB masks the CRCs it stores so, because the CRC of bytes that
    /// hold CRCs is weak.
    #[must_use]
    pub fn value(self) -> u32 {
        self.0.rotate_right(15).wrapping_add(MAGIC_NUMBER)
    }
}

#[cfg(test)]
#[path = "test/crc.rs"]
mod tests;

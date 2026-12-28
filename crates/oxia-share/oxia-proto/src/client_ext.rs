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

//! What Go adds to the messages of the clients, in `client_ext.go`.

use crate::io::oxia::proto::v1::WriteRequest;

/// Why a write is refused: a key of it isn't valid UTF-8.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidKey {
    /// The key of a put.
    #[error("put key is not valid UTF-8: \"{}\"", .0.escape_ascii())]
    Put(Vec<u8>),
    /// The key of a delete.
    #[error("delete key is not valid UTF-8: \"{}\"", .0.escape_ascii())]
    Delete(Vec<u8>),
    /// A bound of a delete range.
    #[error(
        "delete range bound is not valid UTF-8: [\"{}\", \"{}\")",
        .start_inclusive.escape_ascii(),
        .end_exclusive.escape_ascii()
    )]
    DeleteRange {
        /// The start of the range.
        start_inclusive: Vec<u8>,
        /// The end of the range.
        end_exclusive: Vec<u8>,
    },
}

impl WriteRequest {
    /// Checks that the keys of the puts, of the deletes and of the delete ranges are valid
    /// UTF-8, as Go's `ValidateKeys`.
    ///
    /// # Errors
    ///
    /// The first key that isn't.
    pub fn validate_keys(&self) -> Result<(), InvalidKey> {
        let valid = |key: &[u8]| std::str::from_utf8(key).is_ok();
        if let Some(put) = self.puts.iter().find(|put| !valid(&put.key)) {
            return Err(InvalidKey::Put(put.key.clone()));
        }
        if let Some(delete) = self.deletes.iter().find(|delete| !valid(&delete.key)) {
            return Err(InvalidKey::Delete(delete.key.clone()));
        }
        let mut ranges = self.delete_ranges.iter();
        let range =
            ranges.find(|range| !valid(&range.start_inclusive) || !valid(&range.end_exclusive));
        match range {
            Some(range) => Err(InvalidKey::DeleteRange {
                start_inclusive: range.start_inclusive.clone(),
                end_exclusive: range.end_exclusive.clone(),
            }),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "test/client_ext.rs"]
mod tests;

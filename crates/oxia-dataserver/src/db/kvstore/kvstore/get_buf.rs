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

#[cfg(doc)]
use super::kv::Kv;

/// The working space of [`Kv::get`], which the caller keeps from one read to
/// the next: once its buffers have grown to the size of the keys and values, a
/// read allocates nothing (D39), unless it reads past the internal keys on a
/// snapshot, which allocates to make the snapshot.
#[derive(Debug, Default)]
pub struct GetBuf {
    /// The read of the store, or of the snapshot that reads past the internal
    /// keys.
    pub(in crate::db::kvstore) read: roble::GetBuf,
    /// The key read, encoded, then the key found, decoded, when the decoding
    /// is not the key itself.
    pub(in crate::db::kvstore) encoded: Vec<u8>,
    pub(in crate::db::kvstore) key: Vec<u8>,
}

impl GetBuf {
    /// Working space that hasn't been used yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The key that the last read found.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Its value.
    #[must_use]
    pub fn value(&self) -> &[u8] {
        self.read.value()
    }
}

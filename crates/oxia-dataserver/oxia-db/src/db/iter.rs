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

//! The iterators of the reads. Each goes over the store as it was when it was made: the writes
//! committed after it don't change what it returns. It has a reader of its own, which keeps the
//! database open.

use std::time::Instant;

use oxia_proto::io::oxia::proto::v1::GetResponse;
use oxia_proto::proto::StorageEntryView;
use roble::Fs;

use super::inner::SCANNED_AS_STORED_PREFIX;
use super::records::{decode_entry, set_found};
use crate::kvstore::KeyIter;
use crate::{DbError, DbReader};

/// The records of a list, from [`DbReader::list_records`], as Go's `listIterator`.
#[derive(Debug)]
pub(crate) struct ListIter<F: Fs> {
    pub(super) db: DbReader<F>,
    pub(super) it: KeyIter<F>,
    pub(super) end_inclusive: bool,
    /// When it was made, which its latency runs from.
    pub(super) made_at: Instant,
}

/// Records the latency of the list, as Go does once its iterator is closed.
impl<F: Fs> Drop for ListIter<F> {
    fn drop(&mut self) {
        self.db
            .inner
            .metrics
            .list_latency
            .record(self.made_at.elapsed());
    }
}

impl<F: Fs> ListIter<F> {
    /// Whether the end of its range is a part of it.
    pub(super) fn is_end_inclusive(&self) -> bool {
        self.end_inclusive
    }

    /// Whether it is on a record: it is on none past the end of the range, and after an error.
    pub(crate) fn is_valid(&self) -> bool {
        self.it.is_valid()
    }

    /// The key of the record it is on.
    pub(crate) fn key(&self) -> &[u8] {
        self.it.key()
    }

    /// The value of the record it is on, as it is stored.
    pub(crate) fn value(&self) -> &[u8] {
        self.it.value()
    }

    /// Moves to the next record, and returns whether there is one.
    pub(crate) async fn next(&mut self) -> Result<bool, DbError> {
        self.it.next().await
    }
}

/// The records of a range scan, from [`DbReader::scan_records`].
#[derive(Debug)]
pub(crate) struct RangeScanIter<F: Fs> {
    pub(super) it: ListIter<F>,
    pub(super) include_values: bool,
}

impl<F: Fs> RangeScanIter<F> {
    /// Whether the end of its range is a part of it.
    pub(super) fn is_end_inclusive(&self) -> bool {
        self.it.is_end_inclusive()
    }

    /// Whether it is on a record: it is on none past the end of the range, and after an error.
    pub(crate) fn is_valid(&self) -> bool {
        self.it.is_valid()
    }

    /// Moves to the next record, and returns whether there is one.
    pub(crate) async fn next(&mut self) -> Result<bool, DbError> {
        self.it.next().await
    }

    /// Writes the record it is on to `response`: its key, its version, and
    /// its value unless the scan leaves the values out. A notification batch,
    /// which is not an entry, is written as it is stored, with the version of
    /// an empty entry.
    ///
    /// # Panics
    ///
    /// If the iterator is on no record.
    pub(crate) fn record(&self, response: &mut GetResponse) -> Result<(), DbError> {
        let (key, value) = (self.it.key(), self.it.value());
        let entry = if key.starts_with(SCANNED_AS_STORED_PREFIX) {
            StorageEntryView {
                value,
                ..Default::default()
            }
        } else {
            decode_entry(key, value)?
        };
        set_found(response, Some(key), &entry, self.include_values);
        Ok(())
    }
}

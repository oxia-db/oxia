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

use std::cell::Cell;
use std::ops::{Deref, DerefMut};
use std::rc::Rc;

use oxia_common::compare::Encoder;
use oxia_common::metric::Counter;
use oxia_proto::io::oxia::proto::v1::GetResponse;
use oxia_proto::proto::StorageEntryView;
use roble::{FileFs, Fs};

use super::db::SCANNED_AS_STORED_PREFIX;
use super::error::DbError;
use super::read::{ListTimer, record_list};
use super::records::{add_one, decode_entry, set_found, set_not_found};
use crate::db::{DeferredSplitFilter, KeptRecordsIter, kvstore, split_deferred_filter};

/// The keys of a list, from [`Db::list`], as Go's `listIterator`: the iterator of
/// the records kept, which records the latency of the list once dropped.
///
/// [`Db::list`]: crate::db::Db::list
#[derive(Debug)]
pub struct ListIter<F: Fs = FileFs> {
    pub(super) it: KeptRecordsIter<F>,
    pub(super) timer: ListTimer,
}

impl<F: Fs> Deref for ListIter<F> {
    type Target = KeptRecordsIter<F>;

    fn deref(&self) -> &KeptRecordsIter<F> {
        &self.it
    }
}

impl<F: Fs> DerefMut for ListIter<F> {
    fn deref_mut(&mut self) -> &mut KeptRecordsIter<F> {
        &mut self.it
    }
}

impl<F: Fs> Drop for ListIter<F> {
    fn drop(&mut self) {
        record_list(&self.timer);
    }
}

/// The keys of the list of an index, from [`Db::list_prefix`], as Go's
/// `listPrefixIterator`: a [`PrefixIter`] that records the latency of the list
/// once dropped.
///
/// [`Db::list_prefix`]: crate::db::Db::list_prefix
#[derive(Debug)]
pub struct ListPrefixIter<F: Fs = FileFs> {
    pub(super) it: PrefixIter<F>,
    pub(super) timer: ListTimer,
}

impl<F: Fs> Deref for ListPrefixIter<F> {
    type Target = PrefixIter<F>;

    fn deref(&self) -> &PrefixIter<F> {
        &self.it
    }
}

impl<F: Fs> DerefMut for ListPrefixIter<F> {
    fn deref_mut(&mut self) -> &mut PrefixIter<F> {
        &mut self.it
    }
}

impl<F: Fs> Drop for ListPrefixIter<F> {
    fn drop(&mut self) {
        record_list(&self.timer);
    }
}

/// The records of a range scan, from [`Db::range_scan`]. A method that moves
/// it returns whether it is on a record: it is on none past the end of the
/// range, and after an error.
///
/// [`Db::range_scan`]: crate::db::Db::range_scan
#[derive(Debug)]
pub struct RangeScanIter<F: Fs = FileFs> {
    pub(super) it: KeptRecordsIter<F>,
    pub(super) include_values: bool,
    pub(super) timer: ListTimer,
}

impl<F: Fs> Drop for RangeScanIter<F> {
    fn drop(&mut self) {
        record_list(&self.timer);
    }
}

impl<F: Fs> RangeScanIter<F> {
    /// Whether it is on a record.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.it.is_valid()
    }

    /// Moves to the next record.
    pub async fn next(&mut self) -> Result<bool, DbError> {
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
    pub fn record(&self, response: &mut GetResponse) -> Result<(), DbError> {
        let (key, value) = (self.it.key(), self.it.value());
        let entry = if key.starts_with(SCANNED_AS_STORED_PREFIX) {
            StorageEntryView {
                value,
                ..Default::default()
            }
        } else {
            decode_entry(key, value)?
        };
        set_found(response, Some(key), None, &entry, self.include_values);
        Ok(())
    }
}

/// The keys that start with a prefix, from [`Db::key_prefix_iterator`], which
/// also reads the records as the store held them when the iterator was made:
/// the reads of an index find the records of its entries at the same point in
/// time as the entries. A method that moves it returns whether it is on a key.
///
/// [`Db::key_prefix_iterator`]: crate::db::Db::key_prefix_iterator
#[derive(Debug)]
pub struct PrefixIter<F: Fs = FileFs> {
    pub(super) it: kvstore::PrefixIter<F>,
    pub(super) read_ops_total: Rc<Cell<u64>>,
    pub(super) encoder: Encoder,
    pub(super) kept: Option<(Rc<DeferredSplitFilter>, Vec<u8>)>,
    /// The database's, which the reads of records count in, as Go's
    /// `prefixIterator` does.
    pub(super) get_counter: Rc<Counter>,
}

impl<F: Fs> PrefixIter<F> {
    /// Makes the moves skip the entries of the secondary indexes that a split
    /// child with `filter` doesn't keep (see [`PrefixIter::keeps_index_entry`]),
    /// but those from `end` on, if not empty, which the reads of an index
    /// don't go past, as Go's `keptIndexEntries`. Without a filter, it skips
    /// none. It doesn't move.
    pub fn keep_index_entries(&mut self, filter: Option<Rc<DeferredSplitFilter>>, end: &[u8]) {
        self.kept = filter.map(|filter| {
            let mut buf = Vec::new();
            let encoded = if end.is_empty() {
                Vec::new()
            } else {
                self.encoder.encode(end, &mut buf).to_vec()
            };
            (filter, encoded)
        });
    }

    /// Whether a split child with `filter` keeps the entry of a secondary
    /// index at `index_key`, at the point in time of the iterator, as Go's
    /// `KeepsIndexEntry`: it keeps the record of the entry, and the record has
    /// the entry. A key that is no entry is kept: the reads of the index
    /// handle it.
    pub async fn keeps_index_entry(
        &mut self,
        filter: &DeferredSplitFilter,
        index_key: &[u8],
    ) -> Result<bool, DbError> {
        let mut primary_key = Vec::new();
        let Ok(Some(_)) =
            crate::controller::lead::parse_secondary_index_key(index_key, &mut primary_key)
        else {
            return Ok(true);
        };
        let value = self.it.lookup(&primary_key).await?;
        Ok(split_deferred_filter::keeps_index_entry(
            filter,
            index_key,
            &primary_key,
            value,
        ))
    }

    async fn skip(&mut self, forward: bool) -> Result<bool, DbError> {
        let Some((filter, end)) = self.kept.take() else {
            return Ok(self.it.is_valid());
        };
        let skipped = self.skip_with(&filter, &end, forward).await;
        self.kept = Some((filter, end));
        skipped
    }

    async fn skip_with(
        &mut self,
        filter: &DeferredSplitFilter,
        end: &[u8],
        forward: bool,
    ) -> Result<bool, DbError> {
        let mut encoded = Vec::new();
        while self.it.is_valid() {
            let key = self.it.key().to_vec();
            if !end.is_empty() && self.encoder.encode(&key, &mut encoded) >= end {
                return Ok(true);
            }
            if self.keeps_index_entry(filter, &key).await? {
                return Ok(true);
            }
            if forward {
                self.it.next().await?;
            } else {
                self.it.prev().await?;
            }
        }
        Ok(false)
    }

    /// Whether it is on a key.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.it.is_valid()
    }

    /// The key it is on.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        self.it.key()
    }

    /// Moves to the next key with the prefix.
    pub async fn next(&mut self) -> Result<bool, DbError> {
        self.it.next().await?;
        self.skip(true).await
    }

    /// Moves to the previous key with the prefix.
    pub async fn prev(&mut self) -> Result<bool, DbError> {
        self.it.prev().await?;
        self.skip(false).await
    }

    /// Moves to the first key with the prefix at or after `key`.
    pub async fn seek_ge(&mut self, key: &[u8]) -> Result<bool, DbError> {
        self.it.seek_ge(key).await?;
        self.skip(true).await
    }

    /// Moves to the last key with the prefix before `key`.
    pub async fn seek_lt(&mut self, key: &[u8]) -> Result<bool, DbError> {
        self.it.seek_lt(key).await?;
        self.skip(false).await
    }

    /// Writes to `response` the record at `key`, wherever it sorts, as a get
    /// with EQUAL finds it at the point in time of the iterator, for the entry
    /// of an index at `secondary_key` that points to it: its version, and its
    /// value if `include_value`, or KEY_NOT_FOUND, with `key` and
    /// `secondary_key` either way, as Go's reads of an index return it. The
    /// iterator stays where it is.
    pub async fn record(
        &mut self,
        key: &[u8],
        secondary_key: &[u8],
        include_value: bool,
        response: &mut GetResponse,
    ) -> Result<(), DbError> {
        add_one(&self.read_ops_total);
        self.get_counter.inc();
        match self.it.lookup(key).await? {
            Some(value) => {
                let entry = decode_entry(key, value)?;
                set_found(
                    response,
                    Some(key),
                    Some(secondary_key),
                    &entry,
                    include_value,
                );
            }
            None => set_not_found(response, Some(key), Some(secondary_key)),
        }
        Ok(())
    }
}

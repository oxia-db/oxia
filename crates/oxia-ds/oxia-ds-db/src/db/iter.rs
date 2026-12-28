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

use std::rc::Rc;
use std::time::Instant;

use oxia_proto::io::oxia::proto::v1::GetResponse;
use oxia_proto::proto::StorageEntryView;
use roble::Fs;

use super::inner::SCANNED_AS_STORED_PREFIX;
use super::records::{add_one, decode_entry, set_found, set_not_found};
use crate::kvstore::{self, KeyIter};
use crate::sec_indexes::keys::parse_secondary_index_key;
use crate::split::deferred_filter::{self, DeferredSplitFilter};
use crate::{DbError, DbReader};

/// The records of a list, from [`DbReader::list_records`], as Go's `listIterator`. On a split child
/// that still holds records of the other child, it skips those, as Go's `keptRecordsIterator`, but
/// for the internal keys.
#[derive(Debug)]
pub(crate) struct ListIter<F: Fs> {
    pub(super) db: DbReader<F>,
    pub(super) it: KeyIter<F>,
    pub(super) filter: Option<Rc<DeferredSplitFilter>>,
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
        self.it.next().await?;
        skip_records(&mut self.it, self.filter.as_deref()).await?;
        Ok(self.it.is_valid())
    }
}

/// Moves `it` past the records that a split child with `filter`, if any, doesn't keep.
pub(super) async fn skip_records<F: Fs>(
    it: &mut KeyIter<F>,
    filter: Option<&DeferredSplitFilter>,
) -> Result<(), DbError> {
    let Some(filter) = filter else {
        return Ok(());
    };
    while it.is_valid() && !filter.keeps_value(it.key(), it.value()) {
        it.next().await?;
    }
    Ok(())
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
        set_found(response, Some(key), None, &entry, self.include_values);
        Ok(())
    }
}

/// The keys that start with a prefix, from [`DbReader::key_prefix_iterator`], which
/// also reads the records as the store held them when the iterator was made:
/// the reads of an index find the records of its entries at the same point in
/// time as the entries. A method that moves it returns whether it is on a key.
#[derive(Debug)]
pub(crate) struct PrefixIter<F: Fs> {
    pub(super) db: DbReader<F>,
    pub(super) it: kvstore::PrefixIter<F>,
    /// The filter that the moves apply to the entries of an index, and the encoded key where
    /// they stop applying it, or an empty one.
    pub(super) kept: Option<(Rc<DeferredSplitFilter>, Vec<u8>)>,
    /// When it was made for a list, if it was, which the latency of the list runs from.
    pub(super) listed_at: Option<Instant>,
}

/// Records the latency of the list, if it is one, as [`ListIter`] does.
impl<F: Fs> Drop for PrefixIter<F> {
    fn drop(&mut self) {
        if let Some(listed_at) = self.listed_at {
            self.db
                .inner
                .metrics
                .list_latency
                .record(listed_at.elapsed());
        }
    }
}

impl<F: Fs> PrefixIter<F> {
    /// Makes the moves skip the entries of the secondary indexes that a split
    /// child with `filter` doesn't keep (see [`PrefixIter::keeps_index_entry`]),
    /// but those from `end` on, if not empty, which the reads of an index
    /// don't go past, as Go's `keptIndexEntries`. Without a filter, it skips
    /// none. It doesn't move.
    pub(crate) fn keep_index_entries(
        &mut self,
        filter: Option<Rc<DeferredSplitFilter>>,
        end: &[u8],
    ) {
        self.kept = filter.map(|filter| {
            let mut buf = Vec::new();
            let encoded = if end.is_empty() {
                Vec::new()
            } else {
                let encoder = self.db.inner.kv.encoder();
                encoder.encode(end, &mut buf).to_vec()
            };
            (filter, encoded)
        });
    }

    /// Whether a split child with `filter` keeps the entry of a secondary
    /// index at `index_key`, at the point in time of the iterator, as Go's
    /// `KeepsIndexEntry`: it keeps the record of the entry, and the record has
    /// the entry. A key that is no entry is kept: the reads of the index
    /// handle it.
    pub(crate) async fn keeps_index_entry(
        &mut self,
        filter: &DeferredSplitFilter,
        index_key: &[u8],
    ) -> Result<bool, DbError> {
        let mut primary_key = Vec::new();
        let Ok(Some(_)) = parse_secondary_index_key(index_key, &mut primary_key) else {
            return Ok(true);
        };
        let value = self.it.lookup(&primary_key).await?;
        Ok(deferred_filter::keeps_index_entry(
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
        let encoder = self.db.inner.kv.encoder();
        let mut encoded = Vec::new();
        while self.it.is_valid() {
            let key = self.it.key().to_vec();
            if !end.is_empty() && encoder.encode(&key, &mut encoded) >= end {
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
    pub(crate) fn is_valid(&self) -> bool {
        self.it.is_valid()
    }

    /// The key it is on.
    pub(crate) fn key(&self) -> &[u8] {
        self.it.key()
    }

    /// Moves to the next key with the prefix.
    pub(crate) async fn next(&mut self) -> Result<bool, DbError> {
        self.it.next().await?;
        self.skip(true).await
    }

    /// Moves to the previous key with the prefix.
    pub(crate) async fn prev(&mut self) -> Result<bool, DbError> {
        self.it.prev().await?;
        self.skip(false).await
    }

    /// Moves to the first key with the prefix at or after `key`.
    pub(crate) async fn seek_ge(&mut self, key: &[u8]) -> Result<bool, DbError> {
        self.it.seek_ge(key).await?;
        self.skip(true).await
    }

    /// Moves to the last key with the prefix before `key`.
    pub(crate) async fn seek_lt(&mut self, key: &[u8]) -> Result<bool, DbError> {
        self.it.seek_lt(key).await?;
        self.skip(false).await
    }

    /// Writes to `response` the record at `key`, wherever it sorts, as a get
    /// with EQUAL finds it at the point in time of the iterator, for the entry
    /// of an index at `secondary_key` that points to it: its version, and its
    /// value if `include_value`, or KEY_NOT_FOUND, with `key` and
    /// `secondary_key` either way, as Go's reads of an index return it. The
    /// iterator stays where it is. It counts as a get, as in Go.
    pub(crate) async fn record(
        &mut self,
        key: &[u8],
        secondary_key: &[u8],
        include_value: bool,
        response: &mut GetResponse,
    ) -> Result<(), DbError> {
        add_one(&self.db.inner.read_ops_total);
        self.db.inner.metrics.gets.inc();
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

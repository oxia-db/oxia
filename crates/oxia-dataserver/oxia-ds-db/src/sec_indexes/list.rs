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

//! A list through an index: the keys of the records of its entries in a range.

use oxia_ds_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::ListRequestView;
use roble::Fs;

use super::keys::{
    ENTRIES_END, INDEX_KEY_PREFIX, SEPARATOR, parse_secondary_index_key, range_bound,
};
use crate::db::PrefixIter;
use crate::{DbError, DbReader};

/// Lists the keys of the records whose entry in the index of `request` has a
/// secondary key in the range of the request, positioned on the first, as
/// Go's `newSecondaryIndexListIterator`: in the order of the secondary keys,
/// and a record once for each of its entries in the range.
pub(crate) async fn secondary_index_list<F: Fs>(
    db: &DbReader<F>,
    request: &ListRequestView<'_>,
) -> Result<IndexListIter<F>, DbError> {
    IndexListIter::new(
        db,
        request.secondary_index_name.unwrap_or_default(),
        request.start_inclusive,
        request.end_exclusive,
        request.end_inclusive,
    )
    .await
}

/// The entries of an index in the range of a list or of a range scan through
/// it, in the order of the store, which follows the secondary keys. Each move
/// reads the keys of the entry it lands on into buffers that it keeps (D39),
/// and returns whether it is on an entry: it is on none past the end of the
/// range, and after an error.
#[derive(Debug)]
pub(crate) struct IndexListIter<F: Fs> {
    /// The entries of the index, from the start of the range to its end.
    pub(super) it: PrefixIter<F>,
    /// The encoding of the keys, which gives their order in the store.
    encoder: Encoder,
    end_inclusive: bool,
    /// With an inclusive end, the start of the entries of the end key, which
    /// it goes through after the range without its end, skipping the ones of
    /// the secondary keys that extend the end key with the separator. Empty
    /// without.
    end_key_entries: Vec<u8>,
    /// With an inclusive end, the encodings of the end of the range without
    /// the entries of the end key, and of the start of those entries, which
    /// it compares the keys with.
    encoded_end: Vec<u8>,
    encoded_end_key_entries: Vec<u8>,
    /// The encoding of the key of the entry it is on.
    encoded_key: Vec<u8>,
    /// The key of the record of the entry it is on, unescaped.
    pub(super) primary_key: Vec<u8>,
    /// The secondary key of the entry it is on.
    pub(super) secondary_key: Vec<u8>,
    /// Whether it is on an entry.
    pub(super) valid: bool,
}

impl<F: Fs> IndexListIter<F> {
    /// The entries of the index `name` whose secondary key is in [`start`,
    /// `end`), followed, if `end_inclusive`, on a shard with
    /// `FEATURE_RANGE_END_INCLUSIVE`, and if `start` is not after `end`, by the
    /// entries of `end`, positioned on the first.
    pub(super) async fn new(
        db: &DbReader<F>,
        name: &[u8],
        start: &[u8],
        end: &[u8],
        end_inclusive: bool,
    ) -> Result<Self, DbError> {
        let end_inclusive = end_inclusive && db.inner.has_inclusive_ends();
        let encoder = db.inner.kv.encoder();
        let (mut a, mut b) = (Vec::new(), Vec::new());
        // The iterator only visits the entries of the index. With the
        // hierarchical key sorting, they are not contiguous: they are grouped
        // by level, and other internal keys sort between the groups, like the
        // entries of other indexes and the shadow keys of the sessions. A range
        // across levels would take them in.
        let prefix = [INDEX_KEY_PREFIX, name, b"/"].concat();
        let mut read_end = range_bound(&prefix, end);
        let mut end_key_entries = Vec::new();
        let (mut encoded_end, mut encoded_end_key_entries) = (Vec::new(), Vec::new());
        if end_inclusive && encoder.encode(start, &mut a) <= encoder.encode(end, &mut b) {
            // The entries of the end key are the ones that start with the key
            // and the separator, without another separator after it, since the
            // escaped key of the record has none. They sort after the end
            // bound, and before the key followed by the byte after the
            // separator, in either key sorting, where the iterator stops instead
            end_key_entries = [&prefix, end, &[SEPARATOR]].concat();
            encoded_end = encoder.encode(&read_end, &mut a).to_vec();
            encoded_end_key_entries = encoder.encode(&end_key_entries, &mut b).to_vec();
            read_end = [&prefix, end, &[ENTRIES_END]].concat();
        }
        let split_filter = db.inner.deferred_split_filter();
        let mut entries = db.list_prefix(&prefix, &read_end)?;
        entries.keep_index_entries(split_filter, b"");
        let mut it = Self {
            it: entries,
            encoder,
            end_inclusive,
            end_key_entries,
            encoded_end,
            encoded_end_key_entries,
            encoded_key: Vec::new(),
            primary_key: Vec::new(),
            secondary_key: Vec::new(),
            valid: false,
        };
        it.it.seek_ge(&range_bound(&prefix, start)).await?;
        it.read_key().await?;
        Ok(it)
    }

    /// Whether the entries of the end of its range are a part of it.
    pub(crate) fn is_end_inclusive(&self) -> bool {
        self.end_inclusive
    }

    /// Whether it is on an entry.
    pub(crate) fn is_valid(&self) -> bool {
        self.valid
    }

    /// The key of the record of the entry it is on.
    pub(crate) fn key(&self) -> &[u8] {
        &self.primary_key
    }

    /// Moves to the next entry.
    pub(crate) async fn next(&mut self) -> Result<bool, DbError> {
        self.valid = false;
        self.it.next().await?;
        self.read_key().await
    }

    /// Reads the keys of the entry that the iterator is on, if any, and
    /// returns whether it is on one. With an inclusive end, it goes from the
    /// range without its end to the entries of the end key.
    async fn read_key(&mut self) -> Result<bool, DbError> {
        while self.it.is_valid() {
            if self.end_key_entries.is_empty() {
                return self.read_entry();
            }
            let key = self.it.key();
            let encoded = self.encoder.encode(key, &mut self.encoded_key);
            if encoded < self.encoded_end.as_slice() {
                return self.read_entry();
            }
            if encoded < self.encoded_end_key_entries.as_slice() {
                // With the hierarchical sorting, the entries of a key ending in
                // "//" are one level after the end bound, which can be a whole
                // level of entries before them
                self.it.seek_ge(&self.end_key_entries).await?;
            } else if !key[self.end_key_entries.len()..].contains(&SEPARATOR) {
                // The entries from the start of those of the end key to the end
                // of the iterator all start with it, in either key sorting, and
                // only the ones of the end key have no other separator
                return self.read_entry();
            } else {
                // The entry of a secondary key that extends the end key
                self.it.next().await?;
            }
        }
        Ok(false)
    }

    /// Reads the keys of the entry that the iterator is on.
    fn read_entry(&mut self) -> Result<bool, DbError> {
        let key = self.it.key();
        let Some(secondary_key) = parse_secondary_index_key(key, &mut self.primary_key)? else {
            return Err(DbError::InvalidIndexEntryKey { key: key.to_vec() });
        };
        self.secondary_key.clear();
        self.secondary_key.extend_from_slice(secondary_key);
        self.valid = true;
        Ok(true)
    }
}

#[cfg(test)]
#[path = "../test/sec_indexes/list.rs"]
mod tests;

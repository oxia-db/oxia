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

//! What the writes do to the secondary indexes, from `secondary_indexes.go`,
//! and the callback of the writes, which keeps the sessions and the indexes in
//! step with the records. Each secondary index of a record gives it an entry:
//! an empty record, whose key holds the name of the index, the secondary key
//! and the key of the record.
//!
//! A list or a range scan through an index reads the entries of the index in
//! the range of its secondary keys, and a range scan reads the record of each
//! entry, at the same point in time as the entries. A get through an index
//! finds an entry by its secondary key, and reads its record at the same point
//! in time too.
//!
//! The reads of a split child that holds records outside its hash range skip
//! their entries (`kept_index_entries`).

use std::cmp::Ordering;

use oxia_common::compare::Encoder;
use oxia_common::feature::Features;
use oxia_common::url::{path_escape, path_unescape};
use oxia_proto::io::oxia::proto::v1::{
    GetRequestView, GetResponse, KeyComparisonType, ListRequestView, PutRequestView,
    RangeScanRequestView, SecondaryIndexView, Status,
};
use oxia_proto::proto::StorageEntryView;
use oxia_proto::replication::Feature;
use roble::{FileFs, Fs};

use crate::db::kvstore::WriteBatch;
use crate::db::{
    Db, DbError, ListPrefixIter, Notifications, PrefixIter, UpdateCallback, set_not_found,
};

use super::leader_controller::split_deferred_filter::kept_index_entries;
use super::session_manager;

/// The start of the keys of the entries of the secondary indexes.
const INDEX_KEY_PREFIX: &[u8] = b"__oxia/idx/";

/// The byte between the secondary key and the key of the record, in the key of
/// an entry.
const SEPARATOR: u8 = 0x01;

/// The byte after [`SEPARATOR`]. The entries of a secondary key, which start
/// with the key and the separator, sort before the key followed by this byte,
/// in either key sorting.
const ENTRIES_END: u8 = 0x02;

/// The byte before [`SEPARATOR`]. A secondary key that extends another one
/// with it sorts after the other one, but its entries sort before the other
/// one's, which start with the separator where they have this byte.
const NUL: u8 = 0x00;

/// The callback of the writes of the leader and of the followers, as Go's
/// `WrapperUpdateOperationCallback`: a write keeps the shadow keys of the
/// sessions in step with the records, then the entries of their secondary
/// indexes. It keeps the buffers of its keys from one write to the next (D39).
#[derive(Debug, Default)]
pub struct WrapperUpdateCallback {
    /// A key that it reads, writes or deletes.
    key: Vec<u8>,
    /// The key of an ephemeral record of a session that ends.
    record: Vec<u8>,
    /// The indexes of a record and of the put that overwrites it, by their
    /// position among both, sorted by their entry.
    entries: Vec<usize>,
    /// Whether the entry of each of those indexes stays.
    kept: Vec<bool>,
}

impl UpdateCallback for WrapperUpdateCallback {
    /// With FEATURE_SECONDARY_INDEX_NAME_VALIDATION, a put fails with
    /// INVALID_ARGUMENT if the name of one of its indexes has a '/'. The
    /// sessions validate nothing.
    fn validate_put(&self, put: &PutRequestView<'_>, features: Features) -> Status {
        let invalid = features.contains(Feature::FEATURE_SECONDARY_INDEX_NAME_VALIDATION)
            && put
                .secondary_indexes
                .iter()
                .any(|index| index.index_name.contains(&b'/'));
        if invalid {
            Status::INVALID_ARGUMENT
        } else {
            Status::OK
        }
    }

    /// The put writes the entries of its indexes, after deleting those of the
    /// record that it overwrites. With FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED,
    /// it deletes only the entries of the indexes that the record drops, and
    /// writes those of the indexes that it adds.
    async fn on_put<F: Fs>(
        &mut self,
        batch: &mut WriteBatch<'_, F>,
        _: &mut Notifications,
        key: &[u8],
        put: &PutRequestView<'_>,
        existing: Option<&StorageEntryView<'_>>,
        features: Features,
    ) -> Result<Status, DbError> {
        let status =
            session_manager::on_put(batch, key, put, existing, features, &mut self.key).await?;
        if status != Status::OK {
            return Ok(status);
        }
        if let Some(existing) = existing {
            if features.contains(Feature::FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED) {
                self.update_entries(
                    batch,
                    key,
                    &existing.secondary_indexes,
                    &put.secondary_indexes,
                )?;
                return Ok(Status::OK);
            }
            // Without the feature, the entries are all deleted and written
            // again, as by the servers that don't support it: the batch feeds
            // the checksum, which must be the same on every replica
            delete_entries(batch, key, &existing.secondary_indexes, &mut self.key)?;
        }
        write_entries(batch, key, &put.secondary_indexes, &mut self.key)?;
        Ok(Status::OK)
    }

    async fn on_delete<F: Fs>(
        &mut self,
        batch: &mut WriteBatch<'_, F>,
        notifications: &mut Notifications,
        key: &[u8],
        entry: &StorageEntryView<'_>,
        features: Features,
    ) -> Result<(), DbError> {
        session_manager::on_delete(
            batch,
            notifications,
            key,
            entry,
            features,
            &mut self.key,
            &mut self.record,
        )
        .await?;
        delete_entries(batch, key, &entry.secondary_indexes, &mut self.key)
    }
}

impl WrapperUpdateCallback {
    /// Updates the entries of the record at `key`, which a put overwrites,
    /// from those of its `existing` indexes to those of the `updated` ones.
    /// The entries of the indexes that the record keeps are already there: it
    /// deletes the entries of the indexes that it drops, in their order, then
    /// writes those of the indexes that it adds, in theirs.
    fn update_entries<F: Fs>(
        &mut self,
        batch: &mut WriteBatch<'_, F>,
        key: &[u8],
        existing: &[SecondaryIndexView<'_>],
        updated: &[SecondaryIndexView<'_>],
    ) -> Result<(), DbError> {
        let same = |a: &SecondaryIndexView<'_>, b: &SecondaryIndexView<'_>| {
            a.index_name == b.index_name && a.secondary_key == b.secondary_key
        };
        if existing.len() == updated.len() && existing.iter().zip(updated).all(|(a, b)| same(a, b))
        {
            // The usual overwrite: the record keeps all its indexes
            return Ok(());
        }

        // Sorting the indexes by their entry, rather than looking for each
        // among the others, keeps the work in n log n of their number, which
        // the client chooses
        let index = |position: usize| match position.checked_sub(existing.len()) {
            None => &existing[position],
            Some(position) => &updated[position],
        };
        let Self {
            key: buf,
            entries,
            kept,
            ..
        } = self;
        entries.clear();
        entries.extend(0..existing.len() + updated.len());
        entries.sort_unstable_by(|&a, &b| entry(index(a)).cmp(entry(index(b))));
        kept.clear();
        kept.resize(entries.len(), false);
        for indexes in entries.chunk_by(|&a, &b| entry(index(a)).eq(entry(index(b)))) {
            // An entry stays if an existing index and an updated one give it
            let stays = indexes.iter().any(|&position| position < existing.len())
                && indexes.iter().any(|&position| position >= existing.len());
            for &position in indexes {
                kept[position] = stays;
            }
        }

        let (existing_kept, updated_kept) = kept.split_at(existing.len());
        for (index, _) in existing
            .iter()
            .zip(existing_kept)
            .filter(|(_, kept)| !**kept)
        {
            index_key(key, index, buf);
            batch.delete(buf)?;
        }
        for (index, _) in updated.iter().zip(updated_kept).filter(|(_, kept)| !**kept) {
            index_key(key, index, buf);
            batch.put(buf, &[])?;
        }
        Ok(())
    }
}

/// The entry that `index` gives a record, which the key of the entry starts
/// with, after the start of the keys of the entries (see [`index_key`]): the
/// name of the index, a '/' and the secondary key. Before
/// FEATURE_SECONDARY_INDEX_NAME_VALIDATION, a name could have a '/': two
/// indexes with different names can give the same entry, like "x/y" with the
/// secondary key "z", and "x" with "y/z".
fn entry<'a>(index: &SecondaryIndexView<'a>) -> impl Iterator<Item = &'a u8> {
    index
        .index_name
        .iter()
        .chain(b"/")
        .chain(index.secondary_key)
}

/// Writes into `out` the key of the entry that `index` gives the record at
/// `key`: the start of the keys of the entries, the name of the index, a '/',
/// the secondary key, then the separator and the key of the record, escaped.
pub(crate) fn index_key(key: &[u8], index: &SecondaryIndexView<'_>, out: &mut Vec<u8>) {
    out.clear();
    out.extend_from_slice(INDEX_KEY_PREFIX);
    out.extend_from_slice(index.index_name);
    out.push(b'/');
    out.extend_from_slice(index.secondary_key);
    out.push(SEPARATOR);
    path_escape(key, out);
}

/// Writes the entries that the `indexes` of the record at `key` give it.
fn write_entries<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    key: &[u8],
    indexes: &[SecondaryIndexView<'_>],
    buf: &mut Vec<u8>,
) -> Result<(), DbError> {
    for index in indexes {
        index_key(key, index, buf);
        batch.put(buf, &[])?;
    }
    Ok(())
}

/// Deletes the entries that the `indexes` of the record at `key` give it.
pub(crate) fn delete_entries<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    key: &[u8],
    indexes: &[SecondaryIndexView<'_>],
    buf: &mut Vec<u8>,
) -> Result<(), DbError> {
    for index in indexes {
        index_key(key, index, buf);
        batch.delete(buf)?;
    }
    Ok(())
}

/// The keys of the entry of an index at `key`: its secondary key, and the key
/// of its record, unescaped into `primary_key`, as Go's
/// `ParseSecondaryIndexKey` reads them. `None` if `key` is not the key of an
/// entry: no '/' ends the name of its index, or no separator follows. Fails if
/// the key of the record doesn't unescape.
///
/// The name of the index and the secondary key are as the client gave them,
/// so both can be empty, and the secondary key can hold the separator. Only
/// the key of the record is escaped, which never gives a separator: the last
/// one ends the secondary key.
pub(crate) fn parse_secondary_index_key<'a>(
    key: &'a [u8],
    primary_key: &mut Vec<u8>,
) -> Result<Option<&'a [u8]>, DbError> {
    let Some(entry) = key.strip_prefix(INDEX_KEY_PREFIX) else {
        return Ok(None);
    };
    let name_end = entry.iter().position(|&b| b == b'/');
    let separator = entry.iter().rposition(|&b| b == SEPARATOR);
    let (Some(name_end), Some(separator)) = (name_end, separator) else {
        return Ok(None);
    };
    if separator < name_end {
        return Ok(None);
    }
    primary_key.clear();
    if path_unescape(&entry[separator + 1..], primary_key).is_none() {
        return Err(DbError::InvalidIndexEntryKey { key: key.to_vec() });
    }
    Ok(Some(&entry[name_end + 1..separator]))
}

/// Lists the keys of the records whose entry in the index of `request` has a
/// secondary key in the range of the request, positioned on the first, as
/// Go's `newSecondaryIndexListIterator`: in the order of the secondary keys,
/// and a record once for each of its entries in the range.
pub async fn secondary_index_list<F: Fs>(
    db: &Db<F>,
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

/// Scans the records whose entry in the index of `request` has a secondary
/// key in the range of the request, positioned on the first, as Go's
/// `newSecondaryIndexRangeScanIterator`.
pub async fn secondary_index_range_scan<F: Fs>(
    db: &Db<F>,
    request: &RangeScanRequestView<'_>,
) -> Result<IndexRangeScanIter<F>, DbError> {
    let list = IndexListIter::new(
        db,
        request.secondary_index_name.unwrap_or_default(),
        request.start_inclusive,
        request.end_exclusive,
        request.end_inclusive,
    )
    .await?;
    let mut it = IndexRangeScanIter {
        list,
        // Unset is true: the clients that don't know the field want them
        include_values: request.include_values.unwrap_or(true),
        record: GetResponse::default(),
    };
    it.read_record().await?;
    Ok(it)
}

/// The entries of an index in the range of a list or of a range scan through
/// it, in the order of the store, which follows the secondary keys. Each move
/// reads the keys of the entry it lands on into buffers that it keeps (D39),
/// and returns whether it is on an entry: it is on none past the end of the
/// range, and after an error.
#[derive(Debug)]
pub struct IndexListIter<F: Fs = FileFs> {
    /// The entries of the index, from the start of the range to its end.
    it: ListPrefixIter<F>,
    /// The encoding of the keys, which gives their order in the store.
    encoder: Encoder,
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
    primary_key: Vec<u8>,
    /// The secondary key of the entry it is on.
    secondary_key: Vec<u8>,
    /// Whether it is on an entry.
    valid: bool,
}

impl<F: Fs> IndexListIter<F> {
    /// The entries of the index `name` whose secondary key is in [`start`,
    /// `end`), followed, if `end_inclusive` and `start` is not after `end`, by
    /// the entries of `end`, positioned on the first.
    async fn new(
        db: &Db<F>,
        name: &[u8],
        start: &[u8],
        end: &[u8],
        end_inclusive: bool,
    ) -> Result<Self, DbError> {
        let encoder = db.encoder();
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
        // The split filter is taken before the iterator, which holds the
        // entries of its time; the iterator stops at the end, so the kept
        // entries need none
        let split_filter = db.deferred_split_filter();
        let mut entries = db.list_prefix(&prefix, &read_end)?;
        kept_index_entries(split_filter, &mut entries, b"");
        let mut it = Self {
            it: entries,
            encoder,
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

    /// Whether it is on an entry.
    pub fn is_valid(&self) -> bool {
        self.valid
    }

    /// The key of the record of the entry it is on.
    pub fn key(&self) -> &[u8] {
        &self.primary_key
    }

    /// Moves to the next entry.
    pub async fn next(&mut self) -> Result<bool, DbError> {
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

/// The records of the entries of an index in the range of a range scan
/// through it, as they were when it was made, like the entries: a record
/// written or deleted since comes as it was, with its entry. It skips the
/// entries without a record, which the ends of the sessions left behind
/// without FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP. A method that moves it
/// returns whether it is on a record: it is on none past the end of the range,
/// and after an error.
#[derive(Debug)]
pub struct IndexRangeScanIter<F: Fs = FileFs> {
    list: IndexListIter<F>,
    include_values: bool,
    /// The record of the entry it is on.
    record: GetResponse,
}

impl<F: Fs> IndexRangeScanIter<F> {
    /// Whether it is on a record.
    pub fn is_valid(&self) -> bool {
        self.list.is_valid()
    }

    /// The key of the record it is on.
    pub fn key(&self) -> &[u8] {
        self.list.key()
    }

    /// The record it is on, with its key and the secondary key of its entry:
    /// the records come in the order of their secondary keys, which the
    /// clients need to merge those of several shards in that order.
    pub fn record(&self) -> &GetResponse {
        &self.record
    }

    /// Moves to the next record.
    pub async fn next(&mut self) -> Result<bool, DbError> {
        self.list.next().await?;
        self.read_record().await
    }

    /// Reads the record of the entry that the iterator is on, moving to the
    /// next entry while the record is not found, and returns whether it is on
    /// an entry.
    async fn read_record(&mut self) -> Result<bool, DbError> {
        while self.list.is_valid() {
            let list = &mut self.list;
            let (key, secondary_key) = (&list.primary_key, &list.secondary_key);
            list.it
                .record(key, secondary_key, self.include_values, &mut self.record)
                .await
                .inspect_err(|_| list.valid = false)?;
            if self.record.status.as_known() != Some(Status::KEY_NOT_FOUND) {
                return Ok(true);
            }
            self.list.next().await?;
        }
        Ok(false)
    }
}

/// Writes to `response` the record whose entry in the index of `request` the
/// comparison of the request finds from its key, as Go's `secondaryIndexGet`:
/// the record as it was when the get found the entry, with its key and the
/// secondary key of the entry, or KEY_NOT_FOUND without them if the get finds
/// no entry with the key of a record. The entries compare by their secondary
/// keys: a key before the keys that extend it, and the others in the order of
/// the store. Fails on an entry whose key of a record doesn't unescape, and, as
/// Go's does, with an unknown comparison once it is on an entry.
pub async fn secondary_index_get<F: Fs>(
    db: &Db<F>,
    request: &GetRequestView<'_>,
    buf: &mut IndexGetBuf,
    response: &mut GetResponse,
) -> Result<(), DbError> {
    buf.set_index(request.secondary_index_name.unwrap_or_default());
    // The iterator only visits the entries of the index, which the
    // hierarchical key sorting groups by level (see `IndexListIter::new`).
    // The split filter is taken before it, as it holds the entries of its time
    let split_filter = db.deferred_split_filter();
    let mut it = db.key_prefix_iterator(&buf.prefix, b"")?;
    if split_filter.is_some() {
        let end = secondary_get_skip_end(&buf.prefix, request);
        kept_index_entries(split_filter, &mut it, &end);
    }
    get_from(&mut it, db.encoder(), request, buf, response).await
}

/// The entry of the index whose entries start with `prefix` up to which a get
/// of `request` looks for an entry of a record that a split child keeps, as
/// Go's `secondaryGetSkipEnd` (see `kept_index_entries`): an EQUAL or FLOOR get
/// finds an entry of the secondary key of the request, or one before, so it
/// stops after the entries of the key, which sort before the key followed by
/// the byte after the separator. The other gets go as far as they need, and so
/// does a FLOOR get of a key with the separator or NUL: it can find an entry of
/// a shorter key that the key extends, after these entries.
fn secondary_get_skip_end(prefix: &[u8], request: &GetRequestView<'_>) -> Vec<u8> {
    let comparison = request.comparison_type.as_known();
    let floor_of_plain_key = comparison == Some(KeyComparisonType::FLOOR)
        && !request.key.iter().any(|&b| b == NUL || b == SEPARATOR);
    if comparison == Some(KeyComparisonType::EQUAL) || floor_of_plain_key {
        return [prefix, request.key, &[ENTRIES_END]].concat();
    }
    Vec::new()
}

/// The working space of the gets through an index: a caller that keeps it
/// across them makes a get allocate nothing of its own once it has grown
/// (D39).
#[derive(Debug, Default)]
pub struct IndexGetBuf {
    /// The prefix of the entries of the index.
    prefix: Vec<u8>,
    /// The key that the get seeks from: the prefix, the requested key and the
    /// separator.
    search_key: Vec<u8>,
    /// The encoding of the search key, which the entries compare with.
    encoded_search_key: Vec<u8>,
    /// The key of a seek over the entries of other secondary keys: past those
    /// of a key that extends the requested one with the separator, back to
    /// those of the keys that extend it with NUL, and for LOWER, to the end of
    /// those of a shorter key that the requested one extends, and back over
    /// those of the keys that extend that one.
    skip_to: Vec<u8>,
    /// The search key of the secondary key of the entry that the get is on,
    /// and its encoding, when the comparison with the requested key needs
    /// them.
    entry: Vec<u8>,
    encoded_entry: Vec<u8>,
    /// The search key of a shorter key that the requested key extends with the
    /// separator or NUL, whose entries LOWER seeks, and its encoding, which it
    /// compares with the entry it found.
    shorter_key: Vec<u8>,
    encoded_shorter_key: Vec<u8>,
    /// The key of the record of the entry that the get is on, unescaped, and
    /// the secondary key of the entry.
    primary_key: Vec<u8>,
    secondary_key: Vec<u8>,
}

impl IndexGetBuf {
    /// Holds the prefix of the entries of the index `name`.
    fn set_index(&mut self, name: &[u8]) {
        self.prefix.clear();
        self.prefix.extend_from_slice(INDEX_KEY_PREFIX);
        self.prefix.extend_from_slice(name);
        self.prefix.push(b'/');
    }
}

/// The get of `request` from `it`, an iterator over the entries of the index
/// whose prefix `buf` holds: it finds the entry, and reads its record from
/// `it`, at the point in time of the entry.
async fn get_from<F: Fs>(
    it: &mut PrefixIter<F>,
    encoder: Encoder,
    request: &GetRequestView<'_>,
    buf: &mut IndexGetBuf,
    response: &mut GetResponse,
) -> Result<(), DbError> {
    // The entries are the prefix, the secondary key, the separator and the
    // escaped key of the record. With the separator, the search key sorts
    // right before the entries of the requested key in either key sorting.
    // Without it, the search key for "/", or for a key ending in "//", would
    // end in "//", which the hierarchical sorting doesn't count as a level.
    // The entries of a shorter key that the requested key extends with the
    // separator can sort after the search key though, like the ones of "a"
    // after the search key of "a\x01": every byte of an escaped key of a
    // record sorts after the separator. So can those of a shorter key that it
    // extends with NUL, like the ones of "a" after the search key of "a\x00",
    // and the entries of a key that extends it with NUL sort before its search
    // key, like the ones of "a\x00" before the search key of "a"
    buf.search_key.clear();
    buf.search_key.extend_from_slice(&buf.prefix);
    buf.search_key.extend_from_slice(request.key);
    buf.search_key.push(SEPARATOR);
    seek_search_key(it, request.comparison_type.as_known(), buf).await?;
    if !find_entry(it, encoder, request, buf).await? {
        set_not_found(response, None, None);
        return Ok(());
    }
    it.record(
        &buf.primary_key,
        &buf.secondary_key,
        request.include_value,
        response,
    )
    .await
}

/// Moves `it` to where the get of `comparison` from the search key that `buf`
/// holds starts its walk, as Go's `doSecondaryGet` does: for LOWER, to the
/// last entry before the search key, and for HIGHER, to the first one at or
/// after the requested key followed by NUL, where the entries of the keys that
/// extend it with NUL start, before the search key. Otherwise to the first
/// entry at or after the search key, past the entries of the longer secondary
/// keys; then CEILING goes back to the requested key followed by NUL if it is
/// not on an entry of the requested key, and FLOOR to the last entry before
/// the search key if it is on none.
async fn seek_search_key<F: Fs>(
    it: &mut PrefixIter<F>,
    comparison: Option<KeyComparisonType>,
    buf: &mut IndexGetBuf,
) -> Result<(), DbError> {
    match comparison {
        Some(KeyComparisonType::LOWER) => {
            it.seek_lt(&buf.search_key).await?;
            return Ok(());
        }
        Some(KeyComparisonType::HIGHER) => return seek_nul_extensions(it, buf).await,
        _ => {}
    }
    it.seek_ge(&buf.search_key).await?;
    skip_longer_secondary_keys(it, buf).await?;
    if comparison == Some(KeyComparisonType::CEILING) && !is_entry_of_key(it, &buf.search_key) {
        seek_nul_extensions(it, buf).await?;
    }
    if comparison == Some(KeyComparisonType::FLOOR) && !it.is_valid() {
        it.seek_lt(&buf.search_key).await?;
    }
    Ok(())
}

/// Moves `it` to the first entry at or after the requested key followed by
/// NUL, which the entries of the keys that extend it with NUL start with: they
/// sort before its search key, which `buf` holds.
async fn seek_nul_extensions<F: Fs>(
    it: &mut PrefixIter<F>,
    buf: &mut IndexGetBuf,
) -> Result<(), DbError> {
    let IndexGetBuf {
        search_key,
        skip_to,
        ..
    } = buf;
    skip_to.clear();
    skip_to.extend_from_slice(&search_key[..search_key.len() - 1]);
    skip_to.push(NUL);
    it.seek_ge(skip_to).await?;
    Ok(())
}

/// Whether `it` is on an entry of the secondary key whose search key is
/// `search_key`, as Go's `isEntryOfKey`: the escaped key of a record has no
/// separator, so an entry with one after the search key is one of a longer
/// key.
fn is_entry_of_key<F: Fs>(it: &PrefixIter<F>, search_key: &[u8]) -> bool {
    it.is_valid()
        && it
            .key()
            .strip_prefix(search_key)
            .is_some_and(|rest| !rest.contains(&SEPARATOR))
}

/// Moves `it`, at or after the search key that `buf` holds, past the entries
/// of the secondary keys that extend the requested key with the separator,
/// which sort among the entries of the key, with a seek for each key. If the
/// requested key has no entry, it moves back to the search key, where the get
/// goes on.
async fn skip_longer_secondary_keys<F: Fs>(
    it: &mut PrefixIter<F>,
    buf: &mut IndexGetBuf,
) -> Result<(), DbError> {
    let mut skipped = false;
    while it.is_valid() {
        let key = it.key();
        // The escaped key of a record has no separator: one after the search
        // key ends a longer secondary key
        let rest = key.strip_prefix(buf.search_key.as_slice());
        let Some(end) = rest.and_then(|rest| rest.iter().rposition(|&b| b == SEPARATOR)) else {
            break;
        };
        // Its entries, and the ones of the keys that extend it, sort before it
        // followed by the byte after the separator
        buf.skip_to.clear();
        buf.skip_to
            .extend_from_slice(&key[..buf.search_key.len() + end]);
        buf.skip_to.push(ENTRIES_END);
        it.seek_ge(&buf.skip_to).await?;
        skipped = true;
    }
    if skipped && !(it.is_valid() && it.key().starts_with(&buf.search_key)) {
        it.seek_ge(&buf.search_key).await?;
    }
    Ok(())
}

/// Walks `it` from where the seek left it to the entry that the get of
/// `request` finds, as Go's `doSecondaryGet` does, and reads the keys of the
/// entry into `buf`. Returns whether it found an entry with the key of a
/// record. LOWER then looks at the shorter keys that the requested key
/// extends with the separator or NUL, whose entries the walk back from the
/// search key misses.
async fn find_entry<F: Fs>(
    it: &mut PrefixIter<F>,
    encoder: Encoder,
    request: &GetRequestView<'_>,
    buf: &mut IndexGetBuf,
) -> Result<bool, DbError> {
    let IndexGetBuf {
        prefix,
        search_key,
        encoded_search_key,
        entry,
        encoded_entry,
        primary_key,
        secondary_key,
        ..
    } = buf;
    let comparison = request.comparison_type.as_known();
    let search_key = encoder.encode(search_key, encoded_search_key);
    while it.is_valid() {
        read_keys(it.key(), primary_key, secondary_key)?;
        let requested = (request.key, search_key);
        let order = compare_secondary_keys(
            encoder,
            prefix,
            requested,
            secondary_key,
            entry,
            encoded_entry,
        );
        let found = !primary_key.is_empty();
        match comparison {
            Some(KeyComparisonType::EQUAL) => return Ok(found && order == Ordering::Equal),
            // After the search key, an entry that sorts before it is one of a
            // shorter key that the requested key extends: CEILING steps over it
            Some(KeyComparisonType::CEILING) if order != Ordering::Greater => return Ok(found),
            Some(KeyComparisonType::FLOOR) if found && order != Ordering::Less => return Ok(true),
            Some(KeyComparisonType::LOWER) if order == Ordering::Greater => {
                // A shorter key that the requested key extends can sort
                // between the secondary key of the entry and the requested key
                let shorter = last_entry_of_shorter_key(it, encoder, true, buf).await?;
                return Ok(shorter || found);
            }
            Some(KeyComparisonType::HIGHER) if order == Ordering::Less => return Ok(found),
            Some(KeyComparisonType::FLOOR | KeyComparisonType::LOWER) => {
                it.prev().await?;
            }
            // No seek past the requested key for HIGHER: the entries of the
            // keys that extend it with the separator sort among its own
            Some(KeyComparisonType::CEILING | KeyComparisonType::HIGHER) => {
                it.next().await?;
            }
            None => {
                let comparison = request.comparison_type.to_i32();
                return Err(DbError::UnsupportedComparison(comparison));
            }
        }
    }
    if comparison == Some(KeyComparisonType::LOWER) {
        // No key before the requested one has an entry before the search key,
        // but a shorter key that the requested key extends can have some after
        return last_entry_of_shorter_key(it, encoder, false, buf).await;
    }
    Ok(false)
}

/// Reads the keys of the entry at `key` into `primary_key` and
/// `secondary_key`, as Go's `ParseSecondaryIndexKey` does: a key that is not
/// one of an entry, as one without keys. Fails if the key of the record
/// doesn't unescape.
fn read_keys(
    key: &[u8],
    primary_key: &mut Vec<u8>,
    secondary_key: &mut Vec<u8>,
) -> Result<(), DbError> {
    secondary_key.clear();
    match parse_secondary_index_key(key, primary_key)? {
        Some(key) => secondary_key.extend_from_slice(key),
        // Not the key of an entry: Go reads it as one without keys
        None => primary_key.clear(),
    }
    Ok(())
}

/// Compares the requested key, given with the encoding of its search key, with
/// `secondary_key`, the one of an entry, as Go's `compareSecondaryKeys`: a key
/// sorts before the keys that extend it, and the others as their search keys
/// sort in the store, the one of `secondary_key` made in `entry` and encoded
/// in `encoded_entry`. The search key of a key that extends another one with
/// NUL sorts before the other's, unlike the key itself.
fn compare_secondary_keys(
    encoder: Encoder,
    prefix: &[u8],
    (key, encoded_search_key): (&[u8], &[u8]),
    secondary_key: &[u8],
    entry: &mut Vec<u8>,
    encoded_entry: &mut Vec<u8>,
) -> Ordering {
    if key == secondary_key {
        Ordering::Equal
    } else if secondary_key.starts_with(key) {
        Ordering::Less
    } else if key.starts_with(secondary_key) {
        Ordering::Greater
    } else {
        entry.clear();
        entry.extend_from_slice(prefix);
        entry.extend_from_slice(secondary_key);
        entry.push(SEPARATOR);
        Ord::cmp(encoded_search_key, encoder.encode(entry, encoded_entry))
    }
}

/// Moves `it` to the last entry of the longest secondary key that the
/// requested key extends with the separator or NUL, among those that have
/// entries and, if `after_entry`, that sort after the secondary key of the
/// entry that `buf` holds, as Go's `lastEntryOfShorterKey` does, and reads its
/// keys into `buf`. Returns whether that entry has the key of a record: if it
/// hasn't, or if there is none, `buf` keeps the keys it held, and LOWER
/// answers as without the shorter keys, as Go's does.
async fn last_entry_of_shorter_key<F: Fs>(
    it: &mut PrefixIter<F>,
    encoder: Encoder,
    after_entry: bool,
    buf: &mut IndexGetBuf,
) -> Result<bool, DbError> {
    let IndexGetBuf {
        prefix,
        search_key,
        skip_to,
        entry,
        encoded_entry,
        shorter_key,
        encoded_shorter_key,
        primary_key,
        secondary_key,
        ..
    } = buf;
    let key = &search_key[prefix.len()..search_key.len() - 1];
    let ends = key.iter().enumerate().rev();
    for (end, _) in ends.filter(|&(_, &b)| b == SEPARATOR || b == NUL) {
        // The search key of the shorter key: the one of the requested key, up
        // to the end of the shorter key, and the separator
        shorter_key.clear();
        shorter_key.extend_from_slice(&search_key[..prefix.len() + end]);
        shorter_key.push(SEPARATOR);
        if after_entry {
            let shorter = (
                &key[..end],
                encoder.encode(shorter_key, encoded_shorter_key),
            );
            let order = compare_secondary_keys(
                encoder,
                prefix,
                shorter,
                secondary_key,
                entry,
                encoded_entry,
            );
            if order != Ordering::Greater {
                break;
            }
        }
        if seek_last_entry_of(it, shorter_key, skip_to).await? {
            // An entry that is the search key itself has no key of a record
            if it.key() == shorter_key.as_slice() {
                return Ok(false);
            }
            read_keys(it.key(), primary_key, secondary_key)?;
            return Ok(true);
        }
    }
    Ok(false)
}

/// Moves `it` to the last entry of the secondary key whose search key is
/// `search_key`, as Go's `seekLastEntryOf` does, and returns whether there is
/// one. The entries of the keys that extend it with the separator sort among
/// its own: it seeks back over them, to the keys it holds in `skip_to`.
async fn seek_last_entry_of<F: Fs>(
    it: &mut PrefixIter<F>,
    search_key: &[u8],
    skip_to: &mut Vec<u8>,
) -> Result<bool, DbError> {
    // Its entries sort before the key followed by the byte after the separator
    skip_to.clear();
    skip_to.extend_from_slice(&search_key[..search_key.len() - 1]);
    skip_to.push(ENTRIES_END);
    it.seek_lt(skip_to).await?;
    while it.is_valid() {
        let key = it.key();
        let Some(rest) = key.strip_prefix(search_key) else {
            return Ok(false);
        };
        // The escaped key of a record has no separator: one after the search
        // key ends a longer secondary key
        let Some(end) = rest.iter().rposition(|&b| b == SEPARATOR) else {
            return Ok(true);
        };
        // Before the search key of the longer key, and so before its entries
        // and the ones of the keys that extend it
        skip_to.clear();
        skip_to.extend_from_slice(&key[..search_key.len() + end + 1]);
        it.seek_lt(skip_to).await?;
    }
    Ok(false)
}

/// The key that bounds a range through an index at a secondary key: the prefix
/// of the index followed by the key. It sorts among the entries of the index
/// as the key sorts among the keys of the records, in either key sorting.
/// Unlike the search key of a get, it doesn't end in the separator, so that a
/// key ending in "//" keeps the level that the hierarchical sorting gives it,
/// as in the range of the children of a key, like ["/a/", "/a//").
///
/// The entries of a secondary key ending in "//" are the exception: they end
/// in the separator and the escaped key of the record, so the hierarchical
/// sorting puts them one level after the key, and a range can miss them or
/// return them out of order.
fn range_bound(prefix: &[u8], key: &[u8]) -> Vec<u8> {
    let mut bound = [prefix, key].concat();
    if key == b"/" {
        // The prefix ends in '/', so the bound would end in "//", unlike the
        // key, and sort before all the secondary keys with a '/' with the
        // hierarchical sorting. The zero byte keeps it in the level of "/": it
        // makes the smallest key after the bound, so no entry sorts between
        // the two with the natural sorting
        bound.push(0);
    }
    bound
}

#[cfg(test)]
mod tests;

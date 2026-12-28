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

//! A get through an index: the record of the entry that a comparison finds from a secondary key.

use oxia_ds_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{GetRequestView, GetResponse, KeyComparisonType};
use roble::Fs;

use super::find_entry::find_entry;
use super::keys::{ENTRIES_END, INDEX_KEY_PREFIX, NUL, SEPARATOR};
use crate::db::{PrefixIter, set_not_found};
use crate::{DbError, DbReader};

/// Writes to `response` the record whose entry in the index of `request` the
/// comparison of the request finds from its key, as Go's `secondaryIndexGet`:
/// the record as it was when the get found the entry, with its key and the
/// secondary key of the entry, or KEY_NOT_FOUND without them if the get finds
/// no entry with the key of a record. The entries compare by their secondary
/// keys: a key before the keys that extend it, and the others in the order of
/// the store. Fails on an entry whose key of a record doesn't unescape, and, as
/// Go's does, with an unknown comparison once it is on an entry.
pub(crate) async fn secondary_index_get<F: Fs>(
    db: &DbReader<F>,
    request: &GetRequestView<'_>,
    buf: &mut IndexGetBuf,
    response: &mut GetResponse,
) -> Result<(), DbError> {
    buf.set_index(request.secondary_index_name.unwrap_or_default());
    // The iterator only visits the entries of the index, which the
    // hierarchical key sorting groups by level (see `IndexListIter::new`)
    let split_filter = db.inner.deferred_split_filter();
    let mut it = db.key_prefix_iterator(&buf.prefix, b"")?;
    if split_filter.is_some() {
        let end = secondary_get_skip_end(&buf.prefix, request);
        it.keep_index_entries(split_filter, &end);
    }
    get_from(&mut it, db.inner.kv.encoder(), request, buf, response).await
}

/// Where the get of `request` stops skipping the entries that a split child doesn't keep, or an
/// empty key if it doesn't: it goes no further than the entries of the requested key with EQUAL,
/// and with FLOOR, unless a shorter key that the requested one extends has some after them.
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
pub(crate) struct IndexGetBuf {
    /// The prefix of the entries of the index.
    pub(super) prefix: Vec<u8>,
    /// The key that the get seeks from: the prefix, the requested key and the
    /// separator.
    pub(super) search_key: Vec<u8>,
    /// The encoding of the search key, which the entries compare with.
    pub(super) encoded_search_key: Vec<u8>,
    /// The key of a seek over the entries of other secondary keys: past those
    /// of a key that extends the requested one with the separator, back to
    /// those of the keys that extend it with NUL, and for LOWER, to the end of
    /// those of a shorter key that the requested one extends, and back over
    /// those of the keys that extend that one.
    pub(super) skip_to: Vec<u8>,
    /// The search key of the secondary key of the entry that the get is on,
    /// and its encoding, when the comparison with the requested key needs
    /// them.
    pub(super) entry: Vec<u8>,
    pub(super) encoded_entry: Vec<u8>,
    /// The search key of a shorter key that the requested key extends with the
    /// separator or NUL, whose entries LOWER seeks, and its encoding, which it
    /// compares with the entry it found.
    pub(super) shorter_key: Vec<u8>,
    pub(super) encoded_shorter_key: Vec<u8>,
    /// The key of the record of the entry that the get is on, unescaped, and
    /// the secondary key of the entry.
    pub(super) primary_key: Vec<u8>,
    pub(super) secondary_key: Vec<u8>,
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

#[cfg(test)]
#[path = "../test/sec_indexes/get.rs"]
mod tests;

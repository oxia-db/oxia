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

//! The walk of a get through an index to the entry that it finds, and the shorter keys that LOWER
//! looks at.

use std::cmp::Ordering;

use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{GetRequestView, KeyComparisonType};
use roble::Fs;

use oxia_db::{DbError, PrefixIter};

use super::get::IndexGetBuf;
use oxia_db::index_keys::{ENTRIES_END, NUL, SEPARATOR, parse_secondary_index_key};

/// Walks `it` from where the seek left it to the entry that the get of
/// `request` finds, as Go's `doSecondaryGet` does, and reads the keys of the
/// entry into `buf`. Returns whether it found an entry with the key of a
/// record. LOWER then looks at the shorter keys that the requested key
/// extends with the separator or NUL, whose entries the walk back from the
/// search key misses.
pub(super) async fn find_entry<F: Fs>(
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

#[cfg(test)]
#[path = "../../../test/controller/lead/secondary_indexes/find_entry.rs"]
mod tests;

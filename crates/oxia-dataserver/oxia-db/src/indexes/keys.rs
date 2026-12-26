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

//! The keys of the entries of the secondary indexes.

use oxia_key::url::{path_escape, path_unescape};
use oxia_proto::io::oxia::proto::v1::SecondaryIndexView;
use roble::Fs;

use crate::DbError;
use crate::kvstore::WriteBatch;

/// The start of the keys of the entries of the secondary indexes.
pub const INDEX_KEY_PREFIX: &[u8] = b"__oxia/idx/";

/// The byte between the secondary key and the key of the record, in the key of
/// an entry.
pub const SEPARATOR: u8 = 0x01;

/// The byte after [`SEPARATOR`]. The entries of a secondary key, which start
/// with the key and the separator, sort before the key followed by this byte,
/// in either key sorting.
pub const ENTRIES_END: u8 = 0x02;

/// The byte before [`SEPARATOR`]. A secondary key that extends another one
/// with it sorts after the other one, but its entries sort before the other
/// one's, which start with the separator where they have this byte.
pub const NUL: u8 = 0x00;

/// Writes into `out` the key of the entry that `index` gives the record at
/// `key`: the start of the keys of the entries, the name of the index, a '/',
/// the secondary key, then the separator and the key of the record, escaped.
pub fn index_key(key: &[u8], index: &SecondaryIndexView<'_>, out: &mut Vec<u8>) {
    out.clear();
    out.extend_from_slice(INDEX_KEY_PREFIX);
    out.extend_from_slice(index.index_name);
    out.push(b'/');
    out.extend_from_slice(index.secondary_key);
    out.push(SEPARATOR);
    path_escape(key, out);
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
pub fn parse_secondary_index_key<'a>(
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
#[must_use]
pub fn range_bound(prefix: &[u8], key: &[u8]) -> Vec<u8> {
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

/// Deletes the entries that the `indexes` of the record at `key` give it.
pub fn delete_entries<F: Fs>(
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

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/indexes/keys.rs"]
pub mod tests;

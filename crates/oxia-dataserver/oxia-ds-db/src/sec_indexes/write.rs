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

//! What the writes do to the entries of the indexes.

use oxia_proto::io::oxia::proto::v1::{PutRequestView, SecondaryIndexView};
use roble::Fs;

use super::keys::index_key;
use crate::DbError;
use crate::kvstore::WriteBatch;

/// Whether the name of each index of `put` has no '/', which ends the name in the
/// key of an entry.
pub(crate) fn has_valid_names(put: &PutRequestView<'_>) -> bool {
    !put.secondary_indexes
        .iter()
        .any(|index| index.index_name.contains(&b'/'))
}

/// The working space of [`update_entries`], which the writes keep from one to the
/// next (D39).
#[derive(Debug, Default)]
pub(crate) struct EntriesUpdate {
    /// The indexes of a record and of the put that overwrites it, by their
    /// position among both, sorted by their entry.
    entries: Vec<usize>,
    /// Whether the entry of each of those indexes stays.
    kept: Vec<bool>,
}

/// Updates the entries of the record at `key`, which a put overwrites, from
/// those of its `existing` indexes to those of the `updated` ones. The entries of
/// the indexes that the record keeps are already there: it deletes the entries of
/// the indexes that it drops, in their order, then writes those of the indexes
/// that it adds, in theirs. `buf` is the room of the keys.
pub(crate) fn update_entries<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    key: &[u8],
    existing: &[SecondaryIndexView<'_>],
    updated: &[SecondaryIndexView<'_>],
    EntriesUpdate { entries, kept }: &mut EntriesUpdate,
    buf: &mut Vec<u8>,
) -> Result<(), DbError> {
    let same = |a: &SecondaryIndexView<'_>, b: &SecondaryIndexView<'_>| {
        a.index_name == b.index_name && a.secondary_key == b.secondary_key
    };
    if existing.len() == updated.len() && existing.iter().zip(updated).all(|(a, b)| same(a, b)) {
        // The usual overwrite: the record keeps all its indexes
        return Ok(());
    }

    // Sorting the indexes by their entry, rather than looking for each among the
    // others, keeps the work in n log n of their number, which the client chooses
    let index = |position: usize| match position.checked_sub(existing.len()) {
        None => &existing[position],
        Some(position) => &updated[position],
    };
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
    let changed = |(_, kept): &(&SecondaryIndexView<'_>, &bool)| !**kept;
    for (index, _) in existing.iter().zip(existing_kept).filter(changed) {
        index_key(key, index, buf);
        batch.delete(buf)?;
    }
    for (index, _) in updated.iter().zip(updated_kept).filter(changed) {
        index_key(key, index, buf);
        batch.put(buf, &[])?;
    }
    Ok(())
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

/// Writes the entries that the `indexes` of the record at `key` give it.
pub(crate) fn write_entries<F: Fs>(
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

#[cfg(test)]
#[path = "../test/sec_indexes/write.rs"]
mod tests;

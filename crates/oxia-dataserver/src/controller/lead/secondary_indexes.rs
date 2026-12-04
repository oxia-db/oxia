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
//! Not ported yet: the reads through the indexes, with the parsing of the keys
//! of their entries.

use oxia_common::feature::Features;
use oxia_common::url::path_escape;
use oxia_proto::io::oxia::proto::v1::{PutRequestView, SecondaryIndexView, Status};
use oxia_proto::proto::StorageEntryView;
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::db::kvstore::WriteBatch;
use crate::db::{Error, Notifications, UpdateCallback};

use super::session_manager;

/// The start of the keys of the entries of the secondary indexes.
const INDEX_KEY_PREFIX: &[u8] = b"__oxia/idx/";

/// The byte between the secondary key and the key of the record, in the key of
/// an entry.
const SEPARATOR: u8 = 0x01;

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
    ) -> Result<Status, Error> {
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
    ) -> Result<(), Error> {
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
    ) -> Result<(), Error> {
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
fn index_key(key: &[u8], index: &SecondaryIndexView<'_>, out: &mut Vec<u8>) {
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
) -> Result<(), Error> {
    for index in indexes {
        index_key(key, index, buf);
        batch.put(buf, &[])?;
    }
    Ok(())
}

/// Deletes the entries that the `indexes` of the record at `key` give it.
pub(super) fn delete_entries<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    key: &[u8],
    indexes: &[SecondaryIndexView<'_>],
    buf: &mut Vec<u8>,
) -> Result<(), Error> {
    for index in indexes {
        index_key(key, index, buf);
        batch.delete(buf)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;

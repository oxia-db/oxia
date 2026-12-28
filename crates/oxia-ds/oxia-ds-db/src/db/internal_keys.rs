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

//! The internal keys that follow the records: the shadow keys of the ephemeral ones, and the
//! entries of their secondary indexes.

use oxia_proto::io::oxia::proto::v1::{PutRequestView, Status};
use oxia_proto::proto::StorageEntryView;
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::DbError;
use crate::feature::Features;
use crate::kvstore::WriteBatch;
use crate::notifications::Notifications;
use crate::sec_indexes::{EntriesUpdate, delete_entries, update_entries, write_entries};
use crate::session;

/// Keeps the internal keys of the records in step with them, as Go's
/// `WrapperUpdateOperationCallback`: the shadow keys of the sessions first, then the entries of
/// the indexes. The checksum chains the batches, so every member writes the same operations, in
/// the same order. It keeps its buffers from one write to the next (D39).
#[derive(Debug, Default)]
pub(crate) struct InternalKeys {
    /// A key that it reads, writes or deletes.
    key: Vec<u8>,
    /// The key of an ephemeral record of a session that ends.
    record: Vec<u8>,
    update: EntriesUpdate,
}

impl InternalKeys {
    /// Writes to `batch` the internal keys of the record that `put` puts in `key`, which is the
    /// put's or the one that its sequence generated, in place of those of the record that it
    /// replaces, whose entry is `existing`, if any. Returns OK, or, having written nothing, the
    /// status that fails the put.
    ///
    /// With FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED, the entries of the indexes that the record
    /// keeps stay as they are. Without it, they are all deleted and written again, as by the
    /// members that don't support it.
    pub(crate) async fn put<F: Fs>(
        &mut self,
        batch: &mut WriteBatch<'_, F>,
        key: &[u8],
        put: &PutRequestView<'_>,
        existing: Option<&StorageEntryView<'_>>,
        features: Features,
    ) -> Result<Status, DbError> {
        let status = session::on_put(batch, key, put, existing, features, &mut self.key).await?;
        if status != Status::OK {
            return Ok(status);
        }
        let indexes = &put.secondary_indexes;
        if let Some(existing) = existing {
            let existing = &existing.secondary_indexes;
            if features.contains(Feature::FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED) {
                let (update, buf) = (&mut self.update, &mut self.key);
                update_entries(batch, key, existing, indexes, update, buf)?;
                return Ok(Status::OK);
            }
            delete_entries(batch, key, existing, &mut self.key)?;
        }
        write_entries(batch, key, indexes, &mut self.key)?;
        Ok(Status::OK)
    }

    /// Deletes from `batch` the internal keys of the record at `key`, whose entry is `entry`,
    /// with the record. If it is the key of a session, the ephemeral records of the session go
    /// too, and `notifications` records the deletion of each.
    ///
    /// # Errors
    ///
    /// Those of the store, and [`DbError::InvalidShadowKey`].
    pub(crate) async fn delete<F: Fs>(
        &mut self,
        batch: &mut WriteBatch<'_, F>,
        notifications: &mut Notifications,
        key: &[u8],
        entry: &StorageEntryView<'_>,
        features: Features,
    ) -> Result<(), DbError> {
        let (buf, record) = (&mut self.key, &mut self.record);
        session::on_delete(batch, notifications, key, entry, features, buf, record).await?;
        delete_entries(batch, key, &entry.secondary_indexes, &mut self.key)
    }
}

#[cfg(test)]
#[path = "../test/db/internal_keys.rs"]
mod tests;

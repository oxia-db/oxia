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

//! What each operation of a write request does to the batch of the request.

use buffa::MessageField;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRangeRequestView, DeleteRangeResponse, DeleteRequestView, DeleteResponse, PutRequestView,
    PutResponse, Status, WriteRequestView, WriteResponse,
};
use oxia_proto::proto::StorageEntryView;
use roble::Fs;

use super::db::Scratch;
use super::inner::{DELETE_RANGE_THRESHOLD, LOG_TARGET};
use super::records::{decode_entry, put_entry, set_bytes};
use crate::DbError;
use crate::kvstore::WriteBatch;

/// The operations of a write request, which it applies to the batch of the request.
pub(super) struct Operations<'w, 'b, F: Fs> {
    pub(super) batch: &'w mut WriteBatch<'b, F>,
    pub(super) scratch: &'w mut Scratch,
    /// The version id of the last put: the next put has the one after it.
    pub(super) version_id: i64,
    pub(super) timestamp: u64,
}

impl<F: Fs> Operations<'_, '_, F> {
    /// Applies the operations of `request`, the puts, then the deletions, then the range
    /// deletions, and writes the response of each to `response`.
    pub(super) async fn apply(
        &mut self,
        request: WriteRequestView<'_>,
        response: &mut WriteResponse,
    ) -> Result<(), DbError> {
        let (deletes, ranges) = (&request.deletes, &request.delete_ranges);
        response
            .puts
            .resize_with(request.puts.len(), Default::default);
        response
            .deletes
            .resize_with(deletes.len(), Default::default);
        response
            .delete_ranges
            .resize_with(ranges.len(), Default::default);
        // The entry takes the put's secondary indexes
        for (put, response) in request.puts.into_iter().zip(&mut response.puts) {
            self.put(put, response).await?;
        }
        for (delete, response) in deletes.iter().zip(&mut response.deletes) {
            self.delete(delete, response).await?;
        }
        for (range, response) in ranges.iter().zip(&mut response.delete_ranges) {
            self.delete_range(range, response).await?;
        }
        Ok(())
    }

    /// Applies `put`.
    async fn put(
        &mut self,
        mut put: PutRequestView<'_>,
        response: &mut PutResponse,
    ) -> Result<(), DbError> {
        let key = put.key;
        let existing = self.batch.get(key).await?;
        let existing = existing
            .as_deref()
            .map(|value| decode_entry(key, value))
            .transpose()?;
        if !has_expected_version(existing.as_ref(), put.expected_version_id) {
            fail_put(response, Status::UNEXPECTED_VERSION_ID);
            return Ok(());
        }

        let version_id = put.override_version_id.unwrap_or_else(|| {
            self.version_id += 1;
            self.version_id
        });
        let modifications_count = match (put.override_modifications_count, &existing) {
            (Some(count), _) => count,
            (None, Some(existing)) => existing.modifications_count.wrapping_add(1),
            (None, None) => 0,
        };
        let creation_timestamp = existing
            .as_ref()
            .map_or(self.timestamp, |existing| existing.creation_timestamp);
        // A record that is replaced keeps its creation and the fields that
        // this version doesn't know, as in Go
        let entry = StorageEntryView {
            value: put.value,
            version_id,
            modifications_count,
            creation_timestamp,
            modification_timestamp: self.timestamp,
            session_id: put.session_id,
            client_identity: put.client_identity,
            partition_key: put.partition_key,
            secondary_indexes: std::mem::take(&mut put.secondary_indexes),
            __buffa_unknown_fields: existing
                .map(|existing| existing.__buffa_unknown_fields)
                .unwrap_or_default(),
        };
        put_entry(self.batch, &mut self.scratch.sizes, key, &entry)?;
        self.scratch
            .notifications
            .modified(key, version_id, modifications_count);

        response.status = Status::OK.into();
        let version = response.version.get_or_insert_default();
        version.version_id = version_id;
        version.modifications_count = modifications_count;
        version.created_timestamp = creation_timestamp;
        version.modified_timestamp = self.timestamp;
        version.session_id = put.session_id;
        set_bytes(&mut version.client_identity, put.client_identity);
        tracing::debug!(
            target: LOG_TARGET,
            key = %key.escape_ascii(),
            version_id,
            modifications_count,
            created_timestamp = creation_timestamp,
            modified_timestamp = self.timestamp,
            session_id = put.session_id,
            client_identity = put
                .client_identity
                .map(|identity| tracing::field::display(identity.escape_ascii())),
            "Applied put operation"
        );
        Ok(())
    }

    /// Applies `delete`.
    async fn delete(
        &mut self,
        delete: &DeleteRequestView<'_>,
        response: &mut DeleteResponse,
    ) -> Result<(), DbError> {
        let existing = self.batch.get(delete.key).await?;
        let existing = existing
            .as_deref()
            .map(|value| decode_entry(delete.key, value))
            .transpose()?;
        let status = if !has_expected_version(existing.as_ref(), delete.expected_version_id) {
            Status::UNEXPECTED_VERSION_ID
        } else if existing.is_some() {
            self.batch.delete(delete.key)?;
            self.scratch.notifications.deleted(delete.key);
            tracing::debug!(
                target: LOG_TARGET,
                key = %delete.key.escape_ascii(), "Applied delete operation"
            );
            Status::OK
        } else {
            Status::KEY_NOT_FOUND
        };
        response.status = status.into();
        Ok(())
    }

    /// Applies `range`: up to [`DELETE_RANGE_THRESHOLD`] records, it deletes each of them, and
    /// past it, their range.
    async fn delete_range(
        &mut self,
        range: &DeleteRangeRequestView<'_>,
        response: &mut DeleteRangeResponse,
    ) -> Result<(), DbError> {
        let (start, end) = (range.start_inclusive, range.end_exclusive);
        let Scratch {
            notifications,
            range_keys,
            range_key_ends,
            ..
        } = &mut *self.scratch;
        notifications.deleted_range(start, end);

        range_keys.clear();
        range_key_ends.clear();
        let mut count = 0;
        let mut it = self.batch.range_scan(start, end).await?;
        while it.is_valid() {
            let key = it.key();
            count += 1;
            if count <= DELETE_RANGE_THRESHOLD {
                range_keys.extend_from_slice(key);
                range_key_ends.push(range_keys.len());
            }
            // A damaged record fails the write, as when it is deleted alone
            decode_entry(key, it.value())?;
            it.next().await?;
        }

        if count > DELETE_RANGE_THRESHOLD {
            self.batch.delete_range(start, end)?;
        } else {
            let mut key_start = 0;
            for &key_end in range_key_ends.iter() {
                self.batch.delete(&range_keys[key_start..key_end])?;
                key_start = key_end;
            }
        }
        tracing::debug!(
            target: LOG_TARGET,
            key_start = %start.escape_ascii(),
            key_end = %end.escape_ascii(),
            "Applied delete range operation"
        );
        response.status = Status::OK.into();
        Ok(())
    }
}

/// Whether the record at the key of a write, whose entry is `existing` if it
/// has one, has the version id that the write expects, if it expects one: -1
/// expects no record.
fn has_expected_version(existing: Option<&StorageEntryView<'_>>, expected: Option<i64>) -> bool {
    match (existing, expected) {
        (_, None) => true,
        (None, Some(expected)) => expected == -1,
        (Some(existing), Some(expected)) => existing.version_id == expected,
    }
}

/// Fails a put with `status`: it has no version.
fn fail_put(response: &mut PutResponse, status: Status) {
    response.status = status.into();
    response.version = MessageField::none();
}

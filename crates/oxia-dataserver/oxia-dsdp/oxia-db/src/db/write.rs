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

use crate::feature::Features;
use buffa::MessageField;
use oxia_key::INTERNAL_KEY_PREFIX;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRangeRequestView, DeleteRangeResponse, DeleteRequestView, DeleteResponse, PutRequestView,
    PutResponse, Status, WriteRequestView, WriteResponse,
};
use oxia_proto::proto::StorageEntryView;
use oxia_proto::replication::Feature;
use roble::Fs;

use super::callback::UpdateCallback;
use super::db::{DELETE_RANGE_THRESHOLD, LOG_TARGET, Scratch};
use super::records::{decode_entry, decode_record, put_entry, set_bytes};
use crate::error::SequenceError;
use crate::error::{DbError, Rejection};
use crate::kvstore::WriteBatch;
use crate::notifications::NOTIFICATIONS_PREFIX;
use crate::{DeferredSplitFilter, sequences};

/// The expected version id of a put or a delete that asserts that the record
/// does not exist. The server never assigns it, but a put can store it with
/// `override_version_id`, so the check has to treat it as an assertion and not
/// as a version id to compare.
const VERSION_ID_NOT_EXISTS: i64 = -1;

/// A write request being applied to its batch.
pub(super) struct Write<'w, 'b, F: Fs, C> {
    pub(super) batch: &'w mut WriteBatch<'b, F>,
    pub(super) scratch: &'w mut Scratch,
    pub(super) features: Features,
    /// The version id of the last put: the next put has the one after it.
    pub(super) version_id: i64,
    pub(super) timestamp: u64,
    pub(super) callback: &'w mut C,
    /// Whether a range deletion of internal keys deleted notification
    /// batches, which can't stay cached.
    pub(super) records_deleted: bool,
    pub(super) split_filter: Option<&'w DeferredSplitFilter>,
}

/// The kinds of operations of a write request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Put,
    Delete,
    DeleteRange,
}

impl<F: Fs, C: UpdateCallback> Write<'_, '_, F, C> {
    /// Applies the operations of `request`, and writes the response of each
    /// to `response`.
    pub(super) async fn apply(
        &mut self,
        mut request: WriteRequestView<'_>,
        response: &mut WriteResponse,
    ) -> Result<(), DbError> {
        let puts = request.puts.as_mut_vec();
        let deletes = &request.deletes;
        let ranges = &request.delete_ranges;
        response.puts.resize_with(puts.len(), Default::default);
        response
            .deletes
            .resize_with(deletes.len(), Default::default);
        response
            .delete_ranges
            .resize_with(ranges.len(), Default::default);
        let ordered = self.features.contains(Feature::FEATURE_ORDERED_WRITES);
        let (mut p, mut d, mut r) = (0, 0, 0);
        while let Some(op) = next_op(
            ordered,
            puts.get(p).map(|put| put.op_index),
            deletes.get(d).map(|delete| delete.op_index),
            ranges.get(r).map(|range| range.op_index),
        ) {
            match op {
                Op::Put => {
                    // The entry takes the put's secondary indexes
                    let put = std::mem::take(&mut puts[p]);
                    self.put(put, &mut response.puts[p]).await?;
                    p += 1;
                }
                Op::Delete => {
                    self.delete(&deletes[d], &mut response.deletes[d]).await?;
                    d += 1;
                }
                Op::DeleteRange => {
                    self.delete_range(&ranges[r], &mut response.delete_ranges[r])
                        .await?;
                    r += 1;
                }
            }
        }
        Ok(())
    }

    async fn filter_entry(
        &mut self,
        key: &[u8],
        value: Option<Vec<u8>>,
    ) -> Result<Option<Vec<u8>>, DbError> {
        let (Some(filter), Some(bytes)) = (self.split_filter, value.as_deref()) else {
            return Ok(value);
        };
        let Ok(entry) = decode_entry(key, bytes) else {
            return Ok(value);
        };
        if filter.keeps(key, &entry) {
            return Ok(value);
        }
        self.callback
            .on_delete(
                self.batch,
                &mut self.scratch.dropped,
                key,
                &entry,
                self.features,
            )
            .await?;
        self.batch.delete(key)?;
        Ok(None)
    }

    /// Applies `put`.
    async fn put(
        &mut self,
        mut put: PutRequestView<'_>,
        response: &mut PutResponse,
    ) -> Result<(), DbError> {
        let status = self.callback.validate_put(&put, self.features);
        if status != Status::OK {
            fail_put(response, status);
            return Ok(());
        }

        // A sequential put generates its key, which no record has: it never
        // reads one
        let sequential = !put.sequence_key_delta.is_empty();
        let existing = if sequential {
            let key = &mut self.scratch.key;
            match sequences::generate_key(self.batch, &put, self.features, key).await {
                Ok(()) => None,
                Err(SequenceError::BadVersion) => {
                    fail_put(response, Status::UNEXPECTED_VERSION_ID);
                    return Ok(());
                }
                // Only this put fails, rather than the whole request
                Err(SequenceError::InvalidSequentialKey(_))
                    if self
                        .features
                        .contains(Feature::FEATURE_SEQUENCE_KEY_VALIDATION) =>
                {
                    fail_put(response, Status::INVALID_ARGUMENT);
                    return Ok(());
                }
                Err(SequenceError::InvalidSequentialKey(reason)) => {
                    return Err(DbError::WriteRejected(Rejection::InvalidSequentialKey(
                        reason,
                    )));
                }
                Err(SequenceError::Store(e)) => return Err(e),
            }
        } else {
            let existing = self.batch.get(put.key).await?;
            self.filter_entry(put.key, existing).await?
        };
        let key: &[u8] = if sequential {
            &self.scratch.key
        } else {
            put.key
        };
        let existing = existing
            .as_deref()
            .map(|value| decode_record(key, value))
            .transpose()?;
        if !sequential
            && !has_expected_version(existing.as_ref(), put.expected_version_id, self.features)
        {
            fail_put(response, Status::UNEXPECTED_VERSION_ID);
            return Ok(());
        }

        let status = self
            .callback
            .on_put(
                self.batch,
                &mut self.scratch.notifications,
                key,
                &put,
                existing.as_ref(),
                self.features,
            )
            .await?;
        if status != Status::OK {
            fail_put(response, status);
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
        set_bytes(&mut response.key, sequential.then_some(key));
        if sequential {
            self.scratch.sequence_updates.push(put.key, key);
        }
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
        let existing = self.filter_entry(delete.key, existing).await?;
        let existing = existing
            .as_deref()
            .map(|value| decode_record(delete.key, value))
            .transpose()?;
        let status = if !has_expected_version(
            existing.as_ref(),
            delete.expected_version_id,
            self.features,
        ) {
            Status::UNEXPECTED_VERSION_ID
        } else if let Some(existing) = &existing {
            let notifications = &mut self.scratch.notifications;
            self.callback
                .on_delete(
                    self.batch,
                    notifications,
                    delete.key,
                    existing,
                    self.features,
                )
                .await?;
            self.batch.delete(delete.key)?;
            notifications.deleted(delete.key);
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

    /// Applies `range`.
    ///
    /// With `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`, a range covers either
    /// regular keys or internal keys: one that covers both gets
    /// INVALID_ARGUMENT, before the callbacks run and before its notification.
    /// A range of internal keys deletes the notification batches without
    /// reading them, since they are not storage entries. Each replica trims
    /// them when it wants, so the batches in the range differ from one replica
    /// to the next: the range is deleted with a range deletion, whatever its
    /// size, since a deletion of each would make the batches, and the
    /// checksum, differ too.
    async fn delete_range(
        &mut self,
        range: &DeleteRangeRequestView<'_>,
        response: &mut DeleteRangeResponse,
    ) -> Result<(), DbError> {
        let start = range.start_inclusive;
        let mut end = range.end_exclusive;
        let mut internal_keys = false;
        if self
            .features
            .contains(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS)
        {
            if end.is_empty() {
                // A range without an end stops before the internal keys, which
                // sort at or after their prefix with either key encoding. Every
                // regular key sorts before it, but for the natural keys that
                // start with 0xff bytes, which are not valid UTF-8
                end = INTERNAL_KEY_PREFIX;
            }
            let (internal, regular) = self.batch.range_overlaps(start, end);
            if internal && regular {
                response.status = Status::INVALID_ARGUMENT.into();
                return Ok(());
            }
            internal_keys = internal;
        }

        let Scratch {
            notifications,
            range_keys,
            range_key_ends,
            ..
        } = &mut *self.scratch;
        // The notification keeps the end of the request, even an empty one
        // (see Notifications::deleted_range): the end of the scan, the
        // internal key prefix, would read as another range, since the clients
        // don't sort the internal keys after the others
        notifications.deleted_range(start, range.end_exclusive);

        range_keys.clear();
        range_key_ends.clear();
        let mut count = 0;
        let mut it = self.batch.range_scan(start, end).await?;
        while it.is_valid() {
            let key = it.key();
            if internal_keys && key.starts_with(NOTIFICATIONS_PREFIX) {
                self.records_deleted = true;
            } else {
                count += 1;
                if count <= DELETE_RANGE_THRESHOLD {
                    range_keys.extend_from_slice(key);
                    range_key_ends.push(range_keys.len());
                }
                let entry = decode_record(key, it.value())?;
                self.callback
                    .on_delete(self.batch, notifications, key, &entry, self.features)
                    .await?;
            }
            it.next().await?;
        }

        if internal_keys || count > DELETE_RANGE_THRESHOLD {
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

/// The kind of the next operation to apply, given the `op_index` of the next
/// operation of each kind, if there is one: with `ordered`, the one of the
/// lowest index, with ties going to the puts, then the deletions, otherwise
/// all the puts, then the deletions, then the range deletions. The operations
/// without an index all tie, which keeps them in the second order.
fn next_op(ordered: bool, put: Option<u32>, delete: Option<u32>, range: Option<u32>) -> Option<Op> {
    let mut next: Option<(Op, u32)> = None;
    for (op, index) in [
        (Op::Put, put),
        (Op::Delete, delete),
        (Op::DeleteRange, range),
    ] {
        if let Some(index) = index
            && next.is_none_or(|(_, lowest)| ordered && index < lowest)
        {
            next = Some((op, index));
        }
    }
    next.map(|(op, _)| op)
}

/// Whether the record at the key of a write, whose entry is `existing` if it
/// has one, has the version id that the write expects, if it expects one:
/// [`VERSION_ID_NOT_EXISTS`] expects no record.
///
/// A record that exists never satisfies [`VERSION_ID_NOT_EXISTS`], not even
/// one that holds it as its version id. The shard has to have negotiated
/// `FEATURE_EXPECTED_VERSION_ID_NOT_EXISTS` first: a replica that rejects the
/// write while another applies it would commit different data at the same log
/// offset.
fn has_expected_version(
    existing: Option<&StorageEntryView<'_>>,
    expected: Option<i64>,
    features: Features,
) -> bool {
    match (existing, expected) {
        (_, None) => true,
        (None, Some(expected)) => expected == VERSION_ID_NOT_EXISTS,
        (Some(existing), Some(expected)) => {
            let asserts_not_exists = expected == VERSION_ID_NOT_EXISTS
                && features.contains(Feature::FEATURE_EXPECTED_VERSION_ID_NOT_EXISTS);
            !asserts_not_exists && existing.version_id == expected
        }
    }
}

/// Fails a put with `status`: it has no version, nor key.
fn fail_put(response: &mut PutResponse, status: Status) {
    response.status = status.into();
    response.version = MessageField::none();
    response.key = None;
}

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

//! What the writes do to the sessions: the shadow keys of the ephemeral records, and the
//! end of a session when its key is deleted.

use oxia_common::feature::Features;
use oxia_common::url::path_unescape;
use oxia_proto::io::oxia::proto::v1::{PutRequestView, Status};
use oxia_proto::proto::StorageEntryView;
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::db::kvstore::WriteBatch;
use crate::db::{self, Notifications, decode_record};

use super::keys::{as_session_key, session_key, shadow_key, shadow_keys_range};
use crate::controller::lead::secondary_indexes::delete_entries;

/// Writes to `batch` what the put of `key` does to the sessions: an ephemeral
/// put fails with SESSION_DOES_NOT_EXIST unless its session exists, and
/// writes the shadow key of its record. The shadow key of the record that the
/// put replaces, `existing`, if it is ephemeral, is deleted first: unless,
/// with FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION, the put is of the same
/// session, whose shadow key the record already has. `buf` is the room of the
/// keys.
pub(in crate::controller::lead) async fn on_put<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    key: &[u8],
    put: &PutRequestView<'_>,
    existing: Option<&StorageEntryView<'_>>,
    features: Features,
    buf: &mut Vec<u8>,
) -> Result<Status, db::DbError> {
    let Some(session_id) = put.session_id else {
        delete_shadow_key(batch, key, existing, buf)?;
        return Ok(Status::OK);
    };
    session_key(session_id, buf);
    if batch.get(buf).await?.is_none() {
        return Ok(Status::SESSION_DOES_NOT_EXIST);
    }
    if features.contains(Feature::FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION)
        && existing.is_some_and(|existing| existing.session_id == Some(session_id))
    {
        return Ok(Status::OK);
    }
    delete_shadow_key(batch, key, existing, buf)?;
    shadow_key(session_id, key, buf);
    batch.put(buf, &[])?;
    Ok(Status::OK)
}

/// Writes to `batch` what the deletion of the record at `key`, whose entry is
/// `entry`, does to the sessions: the shadow key of the record goes with it,
/// if it is ephemeral.
///
/// The deletion of the key of a session, when the session ends, deletes its
/// shadow keys, and the ephemeral records that they name, with the
/// notification of each. With FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP, the
/// entries of their secondary indexes go with them. Fails on a shadow key that
/// doesn't unescape. `buf` and `record` are the room of the keys.
pub(in crate::controller::lead) async fn on_delete<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    notifications: &mut Notifications,
    key: &[u8],
    entry: &StorageEntryView<'_>,
    features: Features,
    buf: &mut Vec<u8>,
    record: &mut Vec<u8>,
) -> Result<(), db::DbError> {
    delete_shadow_key(batch, key, Some(entry), buf)?;
    let Some(session_key) = as_session_key(key) else {
        return Ok(());
    };
    let (start, end) = shadow_keys_range(session_key, features);
    let mut it = batch.range_scan(&start, &end).await?;
    while it.is_valid() {
        let shadow_key = it.key();
        batch.delete(shadow_key)?;
        record.clear();
        path_unescape(&shadow_key[start.len()..], record).ok_or_else(|| {
            db::DbError::InvalidShadowKey {
                key: shadow_key.to_vec(),
            }
        })?;
        if !record.is_empty() {
            delete_ephemeral_record(batch, notifications, record, features, buf).await?;
        }
        it.next().await?;
    }
    Ok(())
}

/// Deletes the shadow key of the record at `key`, whose entry is `entry`, if
/// it is ephemeral.
pub(crate) fn delete_shadow_key<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    key: &[u8],
    entry: Option<&StorageEntryView<'_>>,
    buf: &mut Vec<u8>,
) -> Result<(), db::DbError> {
    if let Some(session_id) = entry.and_then(|entry| entry.session_id) {
        shadow_key(session_id, key, buf);
        batch.delete(buf)?;
    }
    Ok(())
}

/// Deletes the ephemeral record at `key`, of a session that ends, and
/// notifies its deletion, unless a split child doesn't keep it. With FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP, the
/// entries of its secondary indexes, which its entry lists, go with it.
async fn delete_ephemeral_record<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    notifications: &mut Notifications,
    key: &[u8],
    features: Features,
    buf: &mut Vec<u8>,
) -> Result<(), db::DbError> {
    let index_cleanup = features.contains(Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP);
    let value = if index_cleanup || notifications.needs_deleted_record() {
        batch.get(key).await?
    } else {
        None
    };
    let entry = value
        .as_deref()
        .map(|value| decode_record(key, value))
        .transpose()?;
    if index_cleanup && let Some(entry) = &entry {
        delete_entries(batch, key, &entry.secondary_indexes, buf)?;
    }
    batch.delete(key)?;
    notifications.deleted_record(key, entry.as_ref());
    Ok(())
}

#[cfg(test)]
mod tests;

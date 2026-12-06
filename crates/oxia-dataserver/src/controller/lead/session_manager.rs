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

//! What the writes do to the sessions, from `session_manager.go`. An ephemeral
//! record, of a session, has a shadow key under the key of its session, which
//! holds the session's metadata, and the deletion of that key, when the
//! session ends, deletes the session's ephemeral records.
//!
//! Not ported yet: the session manager, which creates the sessions, keeps them
//! alive and ends them.

use oxia_common::feature::Features;
use oxia_common::url::{path_escape, path_unescape};
use oxia_proto::io::oxia::proto::v1::{PutRequestView, Status};
use oxia_proto::proto::StorageEntryView;
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::db::kvstore::WriteBatch;
use crate::db::{Error, Notifications, decode_record, push_hex16};

use super::secondary_indexes::delete_entries;

/// The start of the keys of the sessions: with a '/' and the id of a session,
/// in hexadecimal, it is the key of the session.
const SESSION_KEY_PREFIX: &[u8] = b"__oxia/session";

/// The length of the key of a session, as Go's `IsSessionKey` reads it.
const SESSION_KEY_LENGTH: usize = SESSION_KEY_PREFIX.len() + 1 + 16;

/// Writes into `key` the key of the session `id`, which holds its metadata:
/// the prefix of the sessions, a '/' and the id in hexadecimal (see
/// [`push_hex16`]).
fn session_key(id: i64, key: &mut Vec<u8>) {
    key.clear();
    key.extend_from_slice(SESSION_KEY_PREFIX);
    key.push(b'/');
    push_hex16(id, key);
}

/// Writes into `out` the shadow key of the ephemeral record at `key`, of the
/// session `id`: the key of the session, a '/' and the key of the record,
/// escaped.
fn shadow_key(id: i64, key: &[u8], out: &mut Vec<u8>) {
    session_key(id, out);
    out.push(b'/');
    path_escape(key, out);
}

/// `key`, if it is the key of a session, as Go's `IsSessionKey` tells it: a
/// key of [`SESSION_KEY_LENGTH`] bytes that starts with the prefix of the
/// sessions, without its '/'.
fn as_session_key(key: &[u8]) -> Option<&[u8; SESSION_KEY_LENGTH]> {
    let key: &[u8; SESSION_KEY_LENGTH] = key.try_into().ok()?;
    key.starts_with(SESSION_KEY_PREFIX).then_some(key)
}

/// The range of the shadow keys of the session whose key is `session_key`,
/// from the key and a '/'.
///
/// It ends at the key and two '/', where, with the natural key sorting, it
/// holds only the shadow keys whose escaped key starts with a byte below '/'.
/// With FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING, it ends at the key, a '/'
/// and 0xff: an escaped key is printable ASCII, which sorts below 0xff with
/// the natural key sorting, and the hierarchical sorting, which encodes the
/// separators as 0xff, encodes this end like the other one.
fn shadow_keys_range(
    session_key: &[u8; SESSION_KEY_LENGTH],
    features: Features,
) -> ([u8; SESSION_KEY_LENGTH + 1], [u8; SESSION_KEY_LENGTH + 2]) {
    let mut start = [b'/'; SESSION_KEY_LENGTH + 1];
    start[..SESSION_KEY_LENGTH].copy_from_slice(session_key);
    let mut end = [b'/'; SESSION_KEY_LENGTH + 2];
    end[..SESSION_KEY_LENGTH].copy_from_slice(session_key);
    if features.contains(Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING) {
        end[SESSION_KEY_LENGTH + 1] = 0xff;
    }
    (start, end)
}

/// Writes to `batch` what the put of `key` does to the sessions: an ephemeral
/// put fails with SESSION_DOES_NOT_EXIST unless its session exists, and
/// writes the shadow key of its record. The shadow key of the record that the
/// put replaces, `existing`, if it is ephemeral, is deleted first: unless,
/// with FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION, the put is of the same
/// session, whose shadow key the record already has. `buf` is the room of the
/// keys.
pub(super) async fn on_put<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    key: &[u8],
    put: &PutRequestView<'_>,
    existing: Option<&StorageEntryView<'_>>,
    features: Features,
    buf: &mut Vec<u8>,
) -> Result<Status, Error> {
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
pub(super) async fn on_delete<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    notifications: &mut Notifications,
    key: &[u8],
    entry: &StorageEntryView<'_>,
    features: Features,
    buf: &mut Vec<u8>,
    record: &mut Vec<u8>,
) -> Result<(), Error> {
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
            Error::InvalidShadowKey {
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
fn delete_shadow_key<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    key: &[u8],
    entry: Option<&StorageEntryView<'_>>,
    buf: &mut Vec<u8>,
) -> Result<(), Error> {
    if let Some(session_id) = entry.and_then(|entry| entry.session_id) {
        shadow_key(session_id, key, buf);
        batch.delete(buf)?;
    }
    Ok(())
}

/// Deletes the ephemeral record at `key`, of a session that ends, and
/// notifies its deletion. With FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP, the
/// entries of its secondary indexes, which its entry lists, go with it.
async fn delete_ephemeral_record<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    notifications: &mut Notifications,
    key: &[u8],
    features: Features,
    buf: &mut Vec<u8>,
) -> Result<(), Error> {
    if features.contains(Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP)
        && let Some(value) = batch.get(key).await?
    {
        let entry = decode_record(key, &value)?;
        delete_entries(batch, key, &entry.secondary_indexes, buf)?;
    }
    batch.delete(key)?;
    notifications.deleted(key);
    Ok(())
}

#[cfg(test)]
mod tests;

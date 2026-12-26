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

//! The keys of the sessions, and the shadow keys of their ephemeral records.

use crate::feature::Features;
use oxia_key::url::path_escape;
use oxia_proto::proto::StorageEntryView;
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::kvstore::WriteBatch;
use crate::{self as db, push_hex16};

/// The start of the keys of the sessions: with a '/' and the id of a session,
/// in hexadecimal, it is the key of the session.
const SESSION_KEY_PREFIX: &[u8] = b"__oxia/session";

/// The length of the key of a session, as Go's `IsSessionKey` reads it.
pub const SESSION_KEY_LENGTH: usize = SESSION_KEY_PREFIX.len() + 1 + 16;

/// Writes into `key` the key of the session `id`, which holds its metadata:
/// the prefix of the sessions, a '/' and the id in hexadecimal (see
/// [`push_hex16`]).
pub fn session_key(id: i64, key: &mut Vec<u8>) {
    key.clear();
    key.extend_from_slice(SESSION_KEY_PREFIX);
    key.push(b'/');
    push_hex16(id, key);
}

/// Writes into `out` the shadow key of the ephemeral record at `key`, of the
/// session `id`: the key of the session, a '/' and the key of the record,
/// escaped.
pub fn shadow_key(id: i64, key: &[u8], out: &mut Vec<u8>) {
    session_key(id, out);
    out.push(b'/');
    path_escape(key, out);
}

/// `key`, if it is the key of a session, as Go's `IsSessionKey` tells it: a
/// key of [`SESSION_KEY_LENGTH`] bytes that starts with the prefix of the
/// sessions, without its '/'.
#[must_use]
pub fn as_session_key(key: &[u8]) -> Option<&[u8; SESSION_KEY_LENGTH]> {
    let key: &[u8; SESSION_KEY_LENGTH] = key.try_into().ok()?;
    key.starts_with(SESSION_KEY_PREFIX).then_some(key)
}

/// The id of the session whose key is `key`, as Go's `KeyToId` reads it: the
/// prefix of the sessions, a '/' and the id in hexadecimal, with an optional
/// sign. `None` if `key` is not such a key, or if its id doesn't fit.
#[must_use]
pub fn key_to_id(key: &[u8]) -> Option<i64> {
    let hex = key.strip_prefix(SESSION_KEY_PREFIX)?.strip_prefix(b"/")?;
    i64::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()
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
#[must_use]
pub fn shadow_keys_range(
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

/// Deletes the shadow key of the record at `key`, whose entry is `entry`, if
/// it is ephemeral.
pub fn delete_shadow_key<F: Fs>(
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
#[path = "../test/sessions/keys.rs"]
pub mod tests;

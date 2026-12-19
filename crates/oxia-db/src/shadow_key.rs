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
//! The keys of the sessions and the shadow keys of their ephemeral records,
//! which the database deletes, and the leader's session manager writes
//! (`oxiad/dataserver/controller/lead` in Go).

use oxia_proto::proto::StorageEntryView;
use oxia_url::path_escape;
use roble::Fs;

use crate::kvstore::WriteBatch;
use crate::{DbError, push_hex16};

/// The start of the keys of the sessions: with a '/' and the id of a session,
/// in hexadecimal, it is the key of the session.
pub const SESSION_KEY_PREFIX: &[u8] = b"__oxia/session";

/// The length of the key of a session, as Go's `IsSessionKey` reads it.
pub const SESSION_KEY_LENGTH: usize = SESSION_KEY_PREFIX.len() + 1 + 16;

/// Writes into `key` the key of the session `id`, which holds its metadata:
/// the prefix of the sessions, a '/' and the id in hexadecimal (see
/// `push_hex16`).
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

/// Deletes the shadow key of the record at `key`, whose entry is `entry`, if
/// it is ephemeral.
pub fn delete_shadow_key<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    key: &[u8],
    entry: Option<&StorageEntryView<'_>>,
    buf: &mut Vec<u8>,
) -> Result<(), DbError> {
    if let Some(session_id) = entry.and_then(|entry| entry.session_id) {
        shadow_key(session_id, key, buf);
        batch.delete(buf)?;
    }
    Ok(())
}

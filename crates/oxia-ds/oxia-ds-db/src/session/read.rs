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

//! What the database holds of the sessions, for a new leader, which restores them.

use std::collections::{BTreeMap, HashSet};

use buffa::MessageView;
use oxia_ds_key::url::path_unescape;
use oxia_proto::io::oxia::proto::v1::{GetRequestView, GetResponse, ListRequestView};
use oxia_proto::proto::SessionMetadataView;
use roble::Fs;

use super::keys::{SESSION_KEY_LENGTH, as_session_key, key_to_id};
use crate::db::decode_entry;
use crate::kvstore::GetBuf;
use crate::{DbError, DbReader};

/// The sessions that a database holds, which a new leader restores.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoredSessions {
    /// The sessions, by their id.
    pub sessions: BTreeMap<i64, StoredSession>,
    /// The keys of the ephemeral records whose session is gone, which the leader deletes.
    pub orphaned_records: Vec<Vec<u8>>,
}

/// The metadata of a session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredSession {
    /// Its timeout, in milliseconds.
    pub timeout_ms: u32,
    /// The identity that its client gave.
    pub client_identity: Box<[u8]>,
}

impl<F: Fs> DbReader<F> {
    /// The sessions that a new leader restores, as Go's `readSessions`: their keys, and their
    /// metadata, which it reads with them, where Go reads it again with a get. It skips, with a
    /// warning, a session whose id or metadata doesn't parse, rather than fail the leader.
    ///
    /// # Errors
    ///
    /// Those of the store, and a damaged record.
    pub(crate) async fn read_sessions(&self) -> Result<StoredSessions, DbError> {
        let request = ListRequestView {
            start_inclusive: b"__oxia/session/",
            // Not "__oxia/session//": with the natural key sorting, '/' sorts
            // before the hex digits of the session ids
            end_exclusive: b"__oxia/session/~",
            include_internal_keys: true,
            ..Default::default()
        };
        // With the natural key sorting, the shadow keys of the ephemeral records,
        // "__oxia/session/<id>/<key>", are in the range too
        let mut session_records = Vec::new();
        let mut shadow_keys = Vec::new();
        let mut it = self.list_records(&request).await?;
        while it.is_valid() {
            if as_session_key(it.key()).is_some() {
                session_records.push((it.key().to_vec(), it.value().to_vec()));
            } else {
                shadow_keys.push(it.key().to_vec());
            }
            it.next().await?;
        }
        tracing::info!(count = session_records.len(), "Recovered sessions");

        let mut sessions = BTreeMap::new();
        for (key, value) in &session_records {
            let entry = decode_entry(key, value)?;
            let Some(id) = key_to_id(key) else {
                tracing::warn!(key = %key.escape_ascii(), "error parsing session key");
                continue;
            };
            match SessionMetadataView::decode_view(entry.value) {
                Ok(metadata) => {
                    let session = StoredSession {
                        timeout_ms: metadata.timeout_ms,
                        client_identity: metadata.identity.into(),
                    };
                    sessions.insert(id, session);
                }
                Err(err) => tracing::warn!(
                    error = %err,
                    session_id = id,
                    key = %key.escape_ascii(),
                    "error unmarshalling session metadata"
                ),
            }
        }

        let session_keys = session_records.iter().map(|(key, _)| &key[..]).collect();
        let orphaned_records = self
            .read_orphaned_records(&session_keys, &shadow_keys)
            .await?;
        Ok(StoredSessions {
            sessions,
            orphaned_records,
        })
    }

    /// The keys of the ephemeral records whose session is gone, as Go's
    /// `readOrphanedEphemerals` finds them: before
    /// FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING, the end of a session left most
    /// of its records behind on a shard with the natural key sorting, and nothing
    /// else deletes them. They are found through their `shadow_keys`, which only
    /// the natural sorting places among the keys of the sessions: with the
    /// hierarchical sorting, the end of a session always deleted all of them.
    ///
    /// A record is orphaned if the session of its shadow key has none of the
    /// `session_keys`, even one whose id or metadata doesn't parse, and if it
    /// exists and is of that session.
    async fn read_orphaned_records(
        &self,
        session_keys: &HashSet<&[u8]>,
        shadow_keys: &[Vec<u8>],
    ) -> Result<Vec<Vec<u8>>, DbError> {
        let mut orphaned = Vec::new();
        let mut key = Vec::new();
        let mut buf = GetBuf::new();
        let mut response = GetResponse::default();
        for shadow_key in shadow_keys {
            // "<session key>/<escaped key>"
            if shadow_key.get(SESSION_KEY_LENGTH) != Some(&b'/') {
                continue;
            }
            let session_key = &shadow_key[..SESSION_KEY_LENGTH];
            if session_keys.contains(session_key) {
                continue;
            }
            let Some(id) = key_to_id(session_key) else {
                continue;
            };
            key.clear();
            if path_unescape(&shadow_key[SESSION_KEY_LENGTH + 1..], &mut key).is_none()
                || key.is_empty()
            {
                continue;
            }
            let request = GetRequestView {
                key: &key,
                ..Default::default()
            };
            self.inner.get(&request, &mut buf, &mut response).await?;
            // Only the record of the session, if it exists
            let version = response.version.as_option();
            if version.and_then(|version| version.session_id) == Some(id) {
                orphaned.push(key.clone());
            }
        }
        Ok(orphaned)
    }
}

#[cfg(test)]
#[path = "../test/session/read.rs"]
mod tests;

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

//! The sessions of a leader, from `session_manager.go`: the session manager,
//! which keeps the sessions of a term alive and restores them when a new
//! leader starts, and what the writes do to the sessions. An ephemeral record,
//! of a session, has a shadow key under the key of its session, which holds
//! the session's metadata, and the deletion of that key, when the session
//! ends, deletes the session's ephemeral records.
//!
//! `Sessions` are the manager of a term, with its writes, through the
//! leader: the put of the key of a new session, whose id is the offset of its
//! entry, and the deletion of the key of a session that ends.
//!
//! The manager records Go's metrics of the sessions: those created, closed
//! and expired, and those live.

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::rc::Rc;
use std::time::Duration;

use buffa::{Message, MessageView};
use oxia_common::constant::{MAX_SESSION_TIMEOUT, MIN_SESSION_TIMEOUT, ProtocolError};
use oxia_common::feature::Features;
use oxia_common::metric::{
    Counter, KeyValue, Unit, UpDownCounter, new_counter, new_up_down_counter,
};
use oxia_common::rpc::grpc;
use oxia_common::url::{path_escape, path_unescape};
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequestView, CloseSessionResponse, CreateSessionRequestView, CreateSessionResponse,
    DeleteRequest, GetRequestView, GetResponse, ListRequestView, PutRequest, PutRequestView,
    Status, WriteRequest,
};
use oxia_proto::proto::{SessionMetadata, SessionMetadataView, StorageEntryView};
use oxia_proto::replication::Feature;
use oxia_runtime::{Instant, Runtime};
use roble::Fs;
use tokio::sync::Notify;

use crate::db::kvstore::{GetBuf, WriteBatch};
use crate::db::{self, Db, Notifications, decode_entry, decode_record, push_hex16};
use crate::rpc::rpc_provider::ReplicationRpc;

use super::leader_controller::{LeaderController, LeaderError};
use super::secondary_indexes::delete_entries;
use super::session::Session;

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

/// The id of the session whose key is `key`, as Go's `KeyToId` reads it: the
/// prefix of the sessions, a '/' and the id in hexadecimal, with an optional
/// sign. `None` if `key` is not such a key, or if its id doesn't fit.
fn key_to_id(key: &[u8]) -> Option<i64> {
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

/// Why a call to the session manager fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SessionError {
    /// The timeout of a new session is out of bounds, as Go's
    /// `ErrInvalidSessionTimeout`: `INVALID_ARGUMENT`.
    #[error("timeoutMs={timeout_ms}: {}", ProtocolError::InvalidSessionTimeout)]
    InvalidSessionTimeout {
        /// The timeout that the client asked for, in milliseconds.
        timeout_ms: u32,
    },
    /// No live session has the id, as Go's `ErrSessionNotFound`: `NOT_FOUND`.
    #[error("{}", ProtocolError::SessionNotFound)]
    SessionNotFound,
    /// The manager is stopped, by a new term or the close of the shard, as
    /// Go's `ErrNodeIsNotLeader`: `ABORTED`, which the clients retry on the
    /// leader of the shard.
    #[error("{}", ProtocolError::NodeIsNotLeader)]
    NodeIsNotLeader,
}

/// The status of the error, as Go's `IntoGrpcStatusError` gives it: the code
/// and the reason of its protocol error, with its own text.
impl From<SessionError> for grpc::Status {
    fn from(error: SessionError) -> Self {
        let protocol = match error {
            SessionError::InvalidSessionTimeout { .. } => ProtocolError::InvalidSessionTimeout,
            SessionError::SessionNotFound => ProtocolError::SessionNotFound,
            SessionError::NodeIsNotLeader => ProtocolError::NodeIsNotLeader,
        };
        protocol.status(error.to_string(), None)
    }
}

/// Checks the timeout of a new session, `timeout_ms`, against the bounds of
/// the timeouts, as Go's `createSession` does.
pub fn validate_session_timeout(timeout_ms: u32) -> Result<(), SessionError> {
    let timeout = Duration::from_millis(u64::from(timeout_ms));
    if timeout > MAX_SESSION_TIMEOUT || timeout < MIN_SESSION_TIMEOUT {
        return Err(SessionError::InvalidSessionTimeout { timeout_ms });
    }
    Ok(())
}

/// The sessions of the leader of a shard, for a term, as Go's
/// `sessionManager`: it keeps them alive, and queues them by their deadline
/// for the task that expires them. The leader owns it, on the core of the
/// shard, and stops it when the term ends. It reads no clock: the times are
/// those that the caller passes.
#[derive(Debug)]
pub struct SessionManager {
    /// The live sessions, by id.
    pub(super) sessions: HashMap<i64, Rc<Session>>,
    /// The expiry queue: the live sessions that the expiry task didn't take
    /// out, by the deadline with which they were queued, their `queued_at`,
    /// then by id.
    pub(super) queue: BTreeSet<(Instant, i64)>,
    /// Whether the term ended, or the shard closed.
    pub(super) stopped: bool,
    pub(super) metrics: SessionMetrics,
}

/// What the manager records of the sessions, as Go's `sessionManager`.
#[derive(Debug)]
pub(super) struct SessionMetrics {
    pub(super) created: Counter,
    pub(super) closed: Counter,
    pub(super) expired: Counter,
    pub(super) active: UpDownCounter,
}

impl SessionMetrics {
    fn new(labels: &[KeyValue]) -> Self {
        let count = Unit("count");
        SessionMetrics {
            created: new_counter(
                "oxia_server_sessions_created",
                "The total number of sessions created",
                count,
                labels,
            ),
            closed: new_counter(
                "oxia_server_sessions_closed",
                "The total number of sessions closed",
                count,
                labels,
            ),
            expired: new_counter(
                "oxia_server_sessions_expired",
                "The total number of sessions expired",
                count,
                labels,
            ),
            active: new_up_down_counter(
                "oxia_server_session_active",
                "The number of sessions currently active",
                count,
                labels,
            ),
        }
    }
}

impl SessionManager {
    /// A manager without sessions, whose metrics have `labels`: those of
    /// its shard.
    pub fn new(labels: &[KeyValue]) -> Self {
        SessionManager {
            sessions: HashMap::new(),
            queue: BTreeSet::new(),
            stopped: false,
            metrics: SessionMetrics::new(labels),
        }
    }

    /// Keeps the session `id` alive, at `now`: its deadline moves to `now`
    /// plus its timeout. Allocates nothing.
    pub fn keep_alive(&self, id: i64, now: Instant) -> Result<(), SessionError> {
        self.get_session(id)?.heartbeat(now);
        Ok(())
    }

    /// Ends the session `id`, which its client closes. The leader then
    /// deletes its key, which deletes its ephemeral records.
    pub fn close_session(&mut self, id: i64) -> Result<(), SessionError> {
        let session = Rc::clone(self.get_session(id)?);
        self.remove_session(id);
        tracing::debug!(
            session_id = id,
            client_identity = %session.client_identity.escape_ascii(),
            "Session closing"
        );
        Ok(())
    }

    /// Takes the session `id` out of the live sessions and of the expiry
    /// queue, if it is live: the expiry task and the client that closes the
    /// session can both remove it.
    pub fn remove_session(&mut self, id: i64) {
        if let Some(session) = self.sessions.remove(&id) {
            self.unqueue(&session);
            self.metrics.active.dec();
        }
    }

    /// Stops the manager, when the term ends or the shard closes: it drops
    /// the sessions, which the leader of the next term restores from the
    /// database, and fails the calls that come after with
    /// [`SessionError::NodeIsNotLeader`].
    pub fn stop(&mut self) {
        self.stopped = true;
        self.metrics.active.sub(self.sessions.len() as i64);
        self.sessions.clear();
        self.queue.clear();
    }

    /// Starts, at `now`, the sessions that a new leader read with
    /// [`read_sessions`]. Returns the keys of the ephemeral records whose
    /// session is gone, which the leader deletes.
    pub fn initialize(&mut self, stored: StoredSessions, now: Instant) -> Vec<Vec<u8>> {
        for (id, (timeout_ms, client_identity)) in stored.sessions {
            self.start_session(id, timeout_ms, &client_identity, now);
        }
        stored.orphaned_records
    }

    /// The live session `id`.
    fn get_session(&self, id: i64) -> Result<&Rc<Session>, SessionError> {
        if self.stopped {
            return Err(SessionError::NodeIsNotLeader);
        }
        self.sessions.get(&id).ok_or_else(|| {
            tracing::warn!(session_id = id, "Session not found");
            SessionError::SessionNotFound
        })
    }
}

/// The session manager of a term, as Go's `sessionManager` is to its leader:
/// the [`SessionManager`], with the clock of its deadlines and the nudge of
/// its expiry task, and its writes, through the leader. The leader owns it
/// while it leads the term, and stops it when the term ends; its calls and its
/// expiry task hold it until they end.
#[derive(Debug)]
pub(super) struct Sessions {
    pub(super) manager: RefCell<SessionManager>,
    /// Wakes the expiry task, when a session is queued ahead of every other,
    /// or the manager stops.
    pub(super) wake: Notify,
    pub(super) runtime: Runtime,
}

impl Sessions {
    pub(super) fn new(runtime: Runtime, labels: &[KeyValue]) -> Self {
        Self {
            manager: RefCell::new(SessionManager::new(labels)),
            wake: Notify::new(),
            runtime,
        }
    }

    /// Starts the sessions that a new leader read, as Go's `Initialize`, and
    /// returns the keys of the ephemeral records whose session is gone.
    pub(super) fn initialize(&self, stored: StoredSessions) -> Vec<Vec<u8>> {
        let now = self.runtime.now();
        self.manager.borrow_mut().initialize(stored, now)
    }

    pub(super) fn is_stopped(&self) -> bool {
        self.manager.borrow().stopped
    }

    /// Stops the manager, as Go's `stop`, and wakes its expiry task, which
    /// then ends.
    pub(super) fn stop(&self) {
        self.manager.borrow_mut().stop();
        self.wake.notify_one();
    }

    pub(super) async fn create_session<F: Fs + 'static, R: ReplicationRpc + 'static>(
        &self,
        leader: &LeaderController<F, R>,
        request: &CreateSessionRequestView<'_>,
    ) -> Result<CreateSessionResponse, LeaderError> {
        let timeout_ms = request.session_timeout_ms;
        validate_session_timeout(timeout_ms)?;
        let metadata = SessionMetadata {
            timeout_ms,
            identity: request.client_identity.into(),
            ..SessionMetadata::default()
        }
        .encode_to_vec();
        let mut session_id = 0;
        let response = leader
            .write_block(self, |offset| {
                session_id = offset;
                let mut key = Vec::new();
                session_key(offset, &mut key);
                WriteRequest {
                    puts: vec![PutRequest {
                        key,
                        value: metadata,
                        ..PutRequest::default()
                    }],
                    ..WriteRequest::default()
                }
            })
            .await?;
        let status = response.puts[0].status;
        if status != Status::OK {
            return Err(LeaderError::SessionNotRegistered { status });
        }
        let identity: &[u8] = request.client_identity;
        let now = self.runtime.now();
        let mut manager = self.manager.borrow_mut();
        if manager.start_session(session_id, timeout_ms, identity, now) {
            self.wake.notify_one();
        }
        manager.metrics.created.inc();
        Ok(CreateSessionResponse {
            session_id,
            ..CreateSessionResponse::default()
        })
    }

    pub(super) fn keep_alive(&self, session_id: i64) -> Result<(), SessionError> {
        self.manager
            .borrow()
            .keep_alive(session_id, self.runtime.now())
    }

    pub(super) async fn close_session<F: Fs + 'static, R: ReplicationRpc + 'static>(
        &self,
        leader: &LeaderController<F, R>,
        request: &CloseSessionRequestView<'_>,
    ) -> Result<CloseSessionResponse, LeaderError> {
        self.manager
            .borrow_mut()
            .close_session(request.session_id)?;
        self.delete_sessions(leader, &[request.session_id]).await?;
        self.manager.borrow().metrics.closed.inc();
        Ok(CloseSessionResponse::default())
    }

    /// Deletes the keys of the sessions `ids`, as Go's `deleteSessions`, which
    /// deletes their ephemeral records. The key of a session already deleted
    /// is deleted again: the expiry and the close of a session can both do it.
    pub(super) async fn delete_sessions<F: Fs + 'static, R: ReplicationRpc + 'static>(
        &self,
        leader: &LeaderController<F, R>,
        ids: &[i64],
    ) -> Result<(), LeaderError> {
        let deletes = ids
            .iter()
            .map(|&id| {
                let mut key = Vec::new();
                session_key(id, &mut key);
                DeleteRequest {
                    key,
                    ..DeleteRequest::default()
                }
            })
            .collect();
        leader
            .write_block(self, |_| WriteRequest {
                deletes,
                ..WriteRequest::default()
            })
            .await?;
        Ok(())
    }
}

/// What a new leader reads of the sessions, with [`read_sessions`].
#[derive(Debug, Default)]
pub struct StoredSessions {
    /// The sessions, by id: the timeout of each, in milliseconds, and the
    /// identity of its client.
    sessions: HashMap<i64, (u32, Box<[u8]>)>,
    /// The keys of the ephemeral records whose session is gone.
    orphaned_records: Vec<Vec<u8>>,
}

/// Reads the sessions that a new leader restores from `db`, as Go's
/// `readSessions`: the keys of the sessions, and their metadata. It skips,
/// with a warning, a session whose id or metadata doesn't parse, rather than
/// fail the election. Fails when a read fails, or on a damaged record.
///
/// The metadata of a session is read with its key, where Go reads it again
/// with a get.
pub async fn read_sessions<F: Fs>(db: &Db<F>) -> Result<StoredSessions, db::DbError> {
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
    let mut it = db.list(&request).await?;
    while it.is_valid() {
        if as_session_key(it.key()).is_some() {
            session_records.push((it.key().to_vec(), it.value().to_vec()));
        } else {
            shadow_keys.push(it.key().to_vec());
        }
        it.next().await?;
    }
    tracing::info!(count = session_records.len(), "Recovered sessions");

    let mut sessions = HashMap::new();
    for (key, value) in &session_records {
        let entry = decode_entry(key, value)?;
        let Some(id) = key_to_id(key) else {
            tracing::warn!(key = %key.escape_ascii(), "error parsing session key");
            continue;
        };
        match SessionMetadataView::decode_view(entry.value) {
            Ok(metadata) => {
                sessions.insert(id, (metadata.timeout_ms, metadata.identity.into()));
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
    let orphaned_records = read_orphaned_records(db, &session_keys, &shadow_keys).await?;
    Ok(StoredSessions {
        sessions,
        orphaned_records,
    })
}

/// The keys of the ephemeral records of `db` whose session is gone, as Go's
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
async fn read_orphaned_records<F: Fs>(
    db: &Db<F>,
    session_keys: &HashSet<&[u8]>,
    shadow_keys: &[Vec<u8>],
) -> Result<Vec<Vec<u8>>, db::DbError> {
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
        db.get(&request, &mut buf, &mut response).await?;
        // Only the record of the session, if it exists
        let version = response.version.as_option();
        if version.and_then(|version| version.session_id) == Some(id) {
            orphaned.push(key.clone());
        }
    }
    Ok(orphaned)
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
pub(super) async fn on_delete<F: Fs>(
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
    // The entry of the record goes with it: read it first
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

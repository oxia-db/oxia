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

use crate::db;

use crate::controller::lead::leader_controller::LeaderError;
use crate::controller::lead::session_manager::sessions::Sessions;
use crate::controller::lead::session_manager::write::on_delete;
use crate::controller::lead::session_manager::write::on_put;
use crate::db::Notifications;
use crate::db::kvstore::WriteBatch;
use oxia_common::feature::Features;
use oxia_proto::io::oxia::proto::v1::PutRequestView;
use oxia_proto::proto::StorageEntryView;
use oxia_proto::replication::Feature;
use oxia_runtime::Instant;
use std::rc::Rc;
use std::time::Duration;

use buffa::{Message, MessageView};
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequestView, CloseSessionResponse, CreateSessionRequest, CreateSessionRequestView,
    PutRequest, Status,
};
use oxia_proto::proto::{SessionMetadata, StorageEntry};
use roble::sim::SimFs;

use crate::controller::lead::leader_controller::tests::{
    Env as LeaderEnv, Lc, become_leader, new_term,
};
use crate::controller::lead::tests::session_of;
use crate::db::tests::{Logs, put, puts};

/// The session of the tests.
pub(in crate::controller::lead::session_manager) const SESSION_ID: i64 = 12345;

/// The key of the records of the tests.
pub(in crate::controller::lead::session_manager) const KEY: &[u8] = b"a/b/c";

/// Ephemeral keys whose escaped form starts with a byte below '/', and above
/// it. With the natural key sorting, the legacy range of the shadow keys of a
/// session only holds the shadow keys of the former.
pub(in crate::controller::lead::session_manager) const EPHEMERAL_KEYS_BELOW_SLASH: [&str; 6] =
    ["!bang", "$dollar", "-dash", ".dot", "/x/y", "é"];

pub(in crate::controller::lead::session_manager) const EPHEMERAL_KEYS_ABOVE_SLASH: [&str; 8] =
    ["0eph", "9", ":colon", "@at", "A", "_under", "a", "~tilde"];

/// The leader of the term 1 of the shard, of key sorting `key_sorting`, with
/// the `features`.
pub(in crate::controller::lead::session_manager) async fn leader(
    env: &LeaderEnv,
    key_sorting: Encoder,
    features: &[Feature],
) -> Rc<Lc> {
    let lc = env.open_with(key_sorting).await;
    new_term(&lc, 1).await.unwrap();
    become_leader(&lc, 1, 1, features).await.unwrap();
    lc
}

/// Closes `lc`, and leads the shard again in the same term, as Go's
/// `reopenLeaderController`.
pub(in crate::controller::lead::session_manager) async fn reopen(
    env: &LeaderEnv,
    lc: Rc<Lc>,
    key_sorting: Encoder,
) -> Rc<Lc> {
    lc.close().await.unwrap();
    drop(lc);
    let lc = env.open_with(key_sorting).await;
    new_term(&lc, 1).await.unwrap();
    become_leader(&lc, 1, 1, &[]).await.unwrap();
    lc
}

pub(crate) async fn create_session(lc: &Lc, timeout_ms: u32) -> Result<i64, LeaderError> {
    let request = CreateSessionRequest {
        shard: 1,
        session_timeout_ms: timeout_ms,
        ..CreateSessionRequest::default()
    };
    let bytes = request.encode_to_vec();
    let view = CreateSessionRequestView::decode_view(&bytes).unwrap();
    Ok(lc.create_session(&view).await?.session_id)
}

pub(in crate::controller::lead::session_manager) fn close_request(
    id: i64,
) -> CloseSessionRequestView<'static> {
    CloseSessionRequestView {
        shard: 1,
        session_id: id,
        ..CloseSessionRequestView::default()
    }
}

pub(crate) async fn close_session(lc: &Lc, id: i64) -> Result<CloseSessionResponse, LeaderError> {
    lc.close_session(&close_request(id)).await
}

pub(in crate::controller::lead::session_manager) async fn assert_not_leader(lc: &Lc, id: i64) {
    assert!(matches!(
        lc.keep_alive(id).await,
        Err(LeaderError::NotLeader)
    ));
    assert!(matches!(
        close_session(lc, id).await,
        Err(LeaderError::NotLeader)
    ));
    assert!(matches!(
        create_session(lc, 60_000).await,
        Err(LeaderError::NotLeader)
    ));
}

pub(in crate::controller::lead::session_manager) async fn session_metadata(
    lc: &Lc,
    id: i64,
) -> Option<SessionMetadata> {
    let value = lc.value_of(&session_of(id)).await?;
    Some(SessionMetadata::decode(&mut &value[..]).unwrap())
}

pub(in crate::controller::lead::session_manager) fn ephemeral(
    key: &str,
    session_id: i64,
) -> PutRequest {
    ephemeral_with(key, key, session_id)
}

pub(in crate::controller::lead::session_manager) fn ephemeral_with(
    key: &str,
    value: &str,
    session_id: i64,
) -> PutRequest {
    PutRequest {
        session_id: Some(session_id),
        ..put(key, value)
    }
}

pub(in crate::controller::lead::session_manager) async fn put_ephemeral(
    lc: &Lc,
    key: &[u8],
    session_id: i64,
) {
    let request = PutRequest {
        session_id: Some(session_id),
        ..put(key, key)
    };
    let response = lc.write(puts(vec![request])).await.unwrap();
    assert_eq!(response.puts[0].status, Status::OK);
}

/// Makes the session `id` due right away, and wakes the expiry task.
pub(in crate::controller::lead::session_manager) fn expire_now(sessions: &Sessions, id: i64) {
    let now = sessions.runtime.now();
    let mut manager = sessions.manager.borrow_mut();
    let session = Rc::clone(&manager.sessions[&id]);
    manager.unqueue(&session);
    session.deadline.set(now);
    session.queued_at.set(Some(now));
    manager.queue.insert((now, id));
    drop(manager);
    sessions.wake.notify_one();
}

/// A put of the key of the tests, of the session `session_id`, if any.
pub(in crate::controller::lead::session_manager) fn ephemeral_put(
    session_id: Option<i64>,
) -> PutRequest {
    PutRequest {
        session_id,
        ..put(KEY, "b")
    }
}

/// Writes to `batch` what `put` does to the sessions, over the record whose
/// entry is `existing`, if any.
pub(in crate::controller::lead::session_manager) async fn session_on_put(
    batch: &mut WriteBatch<'_, SimFs>,
    put: &PutRequest,
    existing: Option<&StorageEntry>,
    features: Features,
) -> Result<Status, db::DbError> {
    let bytes = put.encode_to_vec();
    let view = PutRequestView::decode_view(&bytes).unwrap();
    let existing = existing.map(|entry| entry.encode_to_vec());
    let existing = existing
        .as_deref()
        .map(|bytes| StorageEntryView::decode_view(bytes).unwrap());
    on_put(
        batch,
        &put.key,
        &view,
        existing.as_ref(),
        features,
        &mut Vec::new(),
    )
    .await
}

/// Writes to `batch` what the deletion of the record at `key`, whose entry is
/// `entry`, does to the sessions.
pub(in crate::controller::lead::session_manager) async fn session_on_delete(
    batch: &mut WriteBatch<'_, SimFs>,
    key: &[u8],
    entry: &StorageEntry,
    features: Features,
) -> Result<(), db::DbError> {
    let bytes = entry.encode_to_vec();
    let view = StorageEntryView::decode_view(&bytes).unwrap();
    let notifications = &mut Notifications::default();
    let (buf, record) = (&mut Vec::new(), &mut Vec::new());
    on_delete(batch, notifications, key, &view, features, buf, record).await
}

/// The time `secs` seconds into a test.
pub(in crate::controller::lead::session_manager) fn at(secs: u64) -> Instant {
    Instant::default() + Duration::from_secs(secs)
}

/// The value of the key of a session: its metadata, with the timeout
/// `timeout_ms` and the client `identity`.
pub(in crate::controller::lead::session_manager) fn metadata(
    timeout_ms: u32,
    identity: &str,
) -> Vec<u8> {
    SessionMetadata {
        timeout_ms,
        identity: identity.as_bytes().to_vec(),
        ..Default::default()
    }
    .encode_to_vec()
}

/// The lines that `run` logs about the sessions, from the debug level,
/// without their time.
pub(in crate::controller::lead::session_manager) fn capture_logs(
    run: impl FnOnce(),
) -> Vec<String> {
    // As in test_db_process_write_logs_operations_at_debug_level: with a
    // second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    logs.text()
        .lines()
        .filter(|line| line.contains(" oxia_dataserver::controller::lead::session"))
        .map(|line| line.trim_start().to_owned())
        .collect()
}

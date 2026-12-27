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

//! The shared fixtures of the tests of the sessions, through the leader.

use std::rc::Rc;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use buffa::Message;
use oxia_db::tests::{put, puts, session_of};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{PutRequest, Status};
use oxia_proto::proto::SessionMetadata;
use oxia_proto::replication::Feature;

use crate::error::ShardError;
use crate::state::leader::tests::{Env, Lc, become_leader, new_term};
use crate::{Shard, ShardSession};

/// The time `secs` seconds into a test, for what takes its times as arguments.
pub(in crate::state::leader::session) fn at(secs: u64) -> Instant {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    *START + Duration::from_secs(secs)
}

/// The leader of the term 1 of the shard, of key sorting `key_sorting`, with
/// the `features`.
pub(in crate::state::leader::session) async fn leader(
    env: &Env,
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
pub(in crate::state::leader::session) async fn reopen(
    env: &Env,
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

pub(crate) async fn create_session(lc: &Lc, timeout_ms: u32) -> Result<i64, ShardError> {
    lc.create_session(timeout_ms, b"").await
}

pub(crate) async fn close_session(lc: &Lc, id: i64) -> Result<(), ShardError> {
    lc.close_session(id).await
}

pub(in crate::state::leader::session) async fn assert_not_leader(lc: &Lc, id: i64) {
    assert!(matches!(
        lc.keep_alive(id).await,
        Err(ShardError::NotLeader { .. })
    ));
    assert!(matches!(
        close_session(lc, id).await,
        Err(ShardError::NotLeader { .. })
    ));
    assert!(matches!(
        create_session(lc, 60_000).await,
        Err(ShardError::NotLeader { .. })
    ));
}

pub(in crate::state::leader::session) async fn session_metadata(
    lc: &Lc,
    id: i64,
) -> Option<SessionMetadata> {
    let value = lc.value_of(&session_of(id)).await?;
    Some(SessionMetadata::decode(&mut &value[..]).unwrap())
}

pub(in crate::state::leader::session) fn ephemeral(key: &str, session_id: i64) -> PutRequest {
    ephemeral_with(key, key, session_id)
}

pub(in crate::state::leader::session) fn ephemeral_with(
    key: &str,
    value: &str,
    session_id: i64,
) -> PutRequest {
    PutRequest {
        session_id: Some(session_id),
        ..put(key, value)
    }
}

pub(in crate::state::leader::session) async fn put_ephemeral(lc: &Lc, key: &[u8], session_id: i64) {
    let request = PutRequest {
        session_id: Some(session_id),
        ..put(key, key)
    };
    let response = lc.write_and_wait(puts(vec![request])).await.unwrap();
    assert_eq!(response.puts[0].status, Status::OK);
}

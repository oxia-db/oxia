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

//! The shared fixtures of the leader's tests: the calls that the tests make to the leader, and the requests they send.

use crate::log::tests::entry_at;
use buffa::Message;
use oxia_proto::io::oxia::proto::v1::GetResponse;
use roble::Fs;

use oxia_db::tests::{CapturedLogs, get_value, put, puts};

use super::fixtures::{Lc, NAMESPACE};
use crate::error::ShardError;
use crate::{FencedHead, Leadership, NewTermConfig, Shard};
use oxia_db::DbReader;
use oxia_proto::io::oxia::proto::v1::WriteResponse;
use oxia_proto::replication::{Feature, LogEntry};
use std::time::Duration;

pub(crate) async fn new_term<F: Fs + 'static>(
    lc: &Lc<F>,
    term: i64,
) -> Result<FencedHead, ShardError> {
    lc.new_term(NAMESPACE, term, None).await
}

pub(super) fn become_leader_request(term: i64, replication_factor: u32) -> Leadership {
    Leadership {
        term,
        replication_factor,
        features_supported: Vec::new(),
    }
}

pub(crate) async fn become_leader<F: Fs + 'static>(
    lc: &Lc<F>,
    term: i64,
    replication_factor: u32,
    features: &[Feature],
) -> Result<(), ShardError> {
    let leadership = Leadership {
        features_supported: features.iter().map(|f| (*f).into()).collect(),
        ..become_leader_request(term, replication_factor)
    };
    become_leader_with(lc, &leadership).await
}

pub(crate) async fn become_leader_with<F: Fs + 'static>(
    lc: &Lc<F>,
    leadership: &Leadership,
) -> Result<(), ShardError> {
    lc.become_leader(NAMESPACE, leadership.clone()).await
}

/// Makes `call`, and gives up on it while it waits for a follower: its caller goes away.
pub(super) async fn give_up_on(call: impl Future<Output = Result<(), ShardError>>) {
    let ended = oxia_rt::timeout(Duration::from_millis(100), call).await;
    assert!(ended.is_err(), "it doesn't wait: {ended:?}");
}

pub(super) async fn delete_shard(lc: &Lc, term: i64) -> Result<(), ShardError> {
    lc.delete(NAMESPACE, term).await
}

pub(super) fn head(response: &FencedHead) -> (i64, i64) {
    (response.head_entry_id.term, response.head_entry_id.offset)
}

pub(crate) async fn get<F: Fs>(db: &impl AsRef<DbReader<F>>, key: &str) -> GetResponse {
    oxia_db::tests::get(db, &get_value(key)).await.unwrap()
}

/// The lines that `run` logs about the shard, and about the sessions of its database, without
/// their time.
pub(crate) fn capture_logs(run: impl FnOnce()) -> Vec<String> {
    capture_logs_at(tracing::Level::INFO, run)
}

pub(crate) fn capture_logs_at(level: tracing::Level, run: impl FnOnce()) -> Vec<String> {
    let logs = CapturedLogs::new(level);
    run();
    let mut lines = logs.lines(" oxia_");
    lines.retain(|line| line.contains(" oxia_shard::") || line.contains(" oxia_db::session::"));
    lines
}

pub(crate) async fn write(lc: &Lc, key: &str) -> Result<WriteResponse, ShardError> {
    lc.write_and_wait(puts(vec![put(key, key)])).await
}

pub(in crate::leader) async fn entries(lc: &Lc) -> Vec<LogEntry> {
    let mut entries = Vec::new();
    let wal = lc.wal().await;
    for offset in wal.first_offset()..wal.head() {
        let read = entry_at(&wal, offset as i64).await;
        entries.push(LogEntry::decode_from_slice(&read).unwrap());
    }
    entries
}

pub(crate) async fn new_term_with_features(lc: &Lc, term: i64, features: &[Feature]) {
    let config = NewTermConfig {
        notifications_enabled: true,
        features: features.iter().map(|f| (*f).into()).collect(),
        ..NewTermConfig::default()
    };
    lc.new_term(NAMESPACE, term, Some(config)).await.unwrap();
}

/// The value of the record at `key`.
pub(super) async fn read_value(lc: &Lc, key: &str) -> Option<Vec<u8>> {
    lc.value_of(key.as_bytes()).await
}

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

//! The tests of the writes.

use crate::{Role, ShardWriter};
use buffa::Message;
use oxia_proto::proto::__buffa::oneof::{control_request, log_entry_value};
use oxia_rt::spawn;
use std::time::Duration;

use oxia_db::DatabaseReader;
use oxia_db::tests::{CapturedLogs, put, puts};

use super::fixtures::simulate;
use super::requests::{become_leader, entries, new_term, write};
use crate::error::ShardError;
use buffa::EnumValue;
use oxia_proto::proto::LogEntryValue;
use oxia_proto::replication::Feature;

#[compio::test]
async fn test_leader_controller_feature_enable_is_first_entry_of_term() {
    simulate(async |env| {
        let checksum = Feature::FEATURE_DB_CHECKSUM;
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        write(&lc, "k1").await.unwrap();

        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[checksum]).await.unwrap();
        write(&lc, "k2").await.unwrap();
        assert!(lc.db().await.unwrap().features().contains(checksum));

        let response = new_term(&lc, 3).await.unwrap();
        assert_eq!(response.features_enabled, [EnumValue::from(checksum)]);
        become_leader(&lc, 3, 1, &[checksum]).await.unwrap();
        write(&lc, "k3").await.unwrap();

        let entries = entries(&lc).await;
        let terms: Vec<_> = entries.iter().map(|entry| entry.term).collect();
        assert_eq!(terms, [1, 2, 2, 3]);
        let values: Vec<_> = entries
            .iter()
            .map(|entry| LogEntryValue::decode_from_slice(&entry.value).unwrap())
            .collect();
        assert!(matches!(
            values[0].value,
            Some(log_entry_value::Value::Requests(_))
        ));
        let Some(log_entry_value::Value::ControlRequest(control)) = &values[1].value else {
            panic!("{:?}", values[1]);
        };
        let Some(control_request::Value::FeatureEnable(enable)) = &control.value else {
            panic!("{control:?}");
        };
        assert_eq!(enable.features, [EnumValue::from(checksum)]);
        assert!(matches!(
            values[2].value,
            Some(log_entry_value::Value::Requests(_))
        ));
        assert!(matches!(
            values[3].value,
            Some(log_entry_value::Value::Requests(_))
        ));
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_concurrent_write() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let writes: Vec<_> = (0..10)
            .map(|i| {
                let lc = lc.clone();
                spawn(async move {
                    let response = write(&lc, &format!("key-{i}")).await.unwrap();
                    response.puts[0].version.version_id
                })
            })
            .collect();
        let mut versions = Vec::new();
        for write in writes {
            versions.push(write.await.unwrap());
        }
        versions.sort_unstable();
        assert_eq!(versions, (0..10).collect::<Vec<_>>());
        assert_eq!(lc.applied_offset().await, 9);
        lc.close().await;
    })
    .await;
}

/// A write is synced and applied whether its caller waits for it or not, as Go's
/// log syncs each entry that it appends: the client of a write stream may have
/// left.
#[compio::test]
async fn test_leader_controller_applies_a_write_whose_caller_left() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        drop(lc.write(puts(vec![put("a", "a")])).await.unwrap());
        oxia_rt::sleep(Duration::from_secs(1)).await;
        assert_eq!(lc.applied_offset().await, 0);
        assert_eq!(lc.value_of(b"a").await.as_deref(), Some(&b"a"[..]));
        lc.close().await;
    })
    .await;
}

/// The answer of a write that is applied doesn't wait for the sync of the writes
/// proposed after it, such as the next ones of its stream.
#[compio::test]
async fn test_leader_controller_write_is_answered_during_a_later_sync() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let propose = |key| lc.write(puts(vec![put(key, key)]));
        let (first, second) = (propose("a").await.unwrap(), propose("b").await.unwrap());
        first.await.unwrap();
        let third = propose("c").await.unwrap();
        let answered = oxia_rt::timeout(Duration::from_secs(1), second).await;
        assert!(matches!(answered, Ok(Ok(_))));
        third.await.unwrap();
        lc.close().await;
    })
    .await;
}

/// The entries that the term ended before applying fail. Not in the Go tests.
#[compio::test]
async fn test_leader_controller_new_term_fails_the_entries_not_applied() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        // No other member holds the entry: it isn't committed
        become_leader(&lc, 1, 2, &[]).await.unwrap();
        let proposed = lc.write(puts(vec![put("a", "0")])).await.unwrap();
        new_term(&lc, 2).await.unwrap();
        let err = proposed.await.unwrap_err();
        assert!(
            matches!(err, ShardError::EntryNotApplied { offset: 0 }),
            "{err}"
        );
        lc.close().await;
    })
    .await;
}

/// The writes that the log fails to append fail with its error, as when the
/// log is closed under the leader, and those appended after them fail with
/// what has their clients write again. Not in the Go tests.
#[compio::test]
async fn test_leader_controller_writes_fail_when_the_wal_append_fails() {
    // Its shards may fail to close
    let _logs = CapturedLogs::new(tracing::Level::ERROR);
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.close_log().await;
        let propose = |key| lc.write(puts(vec![put(key, key)]));
        let first = propose("a").await.unwrap();
        let err = first.await.unwrap_err();
        assert!(
            matches!(err, ShardError::LogFailed(fanwal::Error::Closed)),
            "{err}"
        );
        lc.close().await;
    })
    .await;
}

/// A client whose writes are frozen hears so at once.
#[compio::test]
async fn a_frozen_leader_refuses_a_write_at_once() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.leader().unwrap().is_frozen.set(true);
        let err = lc.writer().err().unwrap();
        let role = Role::Leader;
        assert!(
            matches!(err, ShardError::NotLeader { role: r } if r == role),
            "{err}"
        );
        lc.close().await;
    })
    .await;
}

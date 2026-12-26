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

use crate::{Shard, ShardWriter};
use buffa::Message;
use oxia_proto::proto::__buffa::oneof::{control_request, log_entry_value};
use std::time::Duration;

use oxia_db::tests::{commit_offset, put, puts, write_entry};
use oxia_db::{DatabaseReader, Rejection};

use super::fixtures::simulate;
use super::requests::{become_leader, entries, new_term, read_value, write};
use crate::error::ShardError;
use buffa::EnumValue;
use oxia_proto::proto::LogEntryValue;
use oxia_proto::replication::Feature;
use std::rc::Rc;

#[test]
fn test_leader_controller_rejected_write() {
    simulate(async |env| {
        let sequential_put = |deltas: &[u64]| {
            let mut put = put("s", "s");
            put.partition_key = Some("s".into());
            put.sequence_key_delta = deltas.to_vec();
            puts(vec![put])
        };
        for (offset, request) in [
            sequential_put(&[1, 1]),
            sequential_put(&[1]),
            puts(vec![put("b", "b")]),
        ]
        .into_iter()
        .enumerate()
        {
            env.append(&write_entry(offset as i64, request)).await;
        }
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        assert_eq!(read_value(&lc, "b").await, Some(b"b".to_vec()));

        let err = lc.write_and_wait(sequential_put(&[1])).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::WriteRejected(Rejection::InvalidSequentialKey(_))
            ),
            "{err}"
        );
        assert_eq!(commit_offset(&lc.db().await.unwrap()).await, 4);
        assert_eq!(lc.applied_offset().await, 4);
        write(&lc, "c").await.unwrap();
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_feature_enable_is_first_entry_of_term() {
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
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_concurrent_write() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let writes: Vec<_> = (0..10)
            .map(|i| {
                let lc = Rc::clone(&lc);
                env.runtime.spawn(async move {
                    let response = write(&lc, &format!("key-{i}")).await.unwrap();
                    response.puts[0].version.version_id
                })
            })
            .collect();
        let mut versions = Vec::new();
        for write in writes {
            versions.push(write.await);
        }
        versions.sort_unstable();
        assert_eq!(versions, (0..10).collect::<Vec<_>>());
        assert_eq!(lc.applied_offset().await, 9);
        lc.close().await.unwrap();
    });
}

/// A write is synced and applied whether its caller waits for it or not, as Go's
/// log syncs each entry that it appends: the client of a write stream may have
/// left.
#[test]
fn test_leader_controller_applies_a_write_whose_caller_left() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        drop(lc.write(puts(vec![put("a", "a")])).await.unwrap());
        oxia_rt::sleep(Duration::from_secs(1)).await;
        assert_eq!(lc.applied_offset().await, 0);
        assert_eq!(lc.value_of(b"a").await.as_deref(), Some(&b"a"[..]));
        lc.close().await.unwrap();
    });
}

/// The answer of a write that is applied doesn't wait for the sync of the writes
/// proposed after it, such as the next ones of its stream.
#[test]
fn test_leader_controller_write_is_answered_during_a_later_sync() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let propose = |key| lc.write(puts(vec![put(key, key)]));
        let (first, second) = (propose("a").await.unwrap(), propose("b").await.unwrap());
        first.await.unwrap();
        let third = propose("c").await.unwrap();
        let answered = oxia_rt::timeout(Duration::from_secs(1), second).await;
        assert!(matches!(answered, Ok(Ok(_))));
        third.await.unwrap();
        lc.close().await.unwrap();
    });
}

/// The entries that the term ended before applying fail. Not in the Go tests.
#[test]
fn test_leader_controller_new_term_fails_the_entries_not_applied() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        // No other member holds the entry: it isn't committed
        become_leader(&lc, 1, 2, &[]).await.unwrap();
        let proposed = lc.write(puts(vec![put("a", "0")])).await.unwrap();
        new_term(&lc, 2).await.unwrap();
        let err = proposed.await.unwrap_err();
        assert!(matches!(err, ShardError::NotApplied { offset: 0 }), "{err}");
        lc.close().await.unwrap();
    });
}

/// The writes that the log fails to append fail with its error, as when the
/// log is closed under the leader, and those appended after them fail with
/// what has their clients write again. Not in the Go tests.
#[test]
fn test_leader_controller_writes_fail_when_the_wal_append_fails() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.close_log().await;
        let propose = |key| lc.write(puts(vec![put(key, key)]));
        let first = propose("a").await.unwrap();
        let err = first.await.unwrap_err();
        assert!(
            matches!(err, ShardError::Log(fanwal::Error::Closed)),
            "{err}"
        );
        let _ = lc.close().await;
    });
}

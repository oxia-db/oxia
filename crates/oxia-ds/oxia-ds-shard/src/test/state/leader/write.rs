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

use crate::state::leader::session::MIN_SESSION_TIMEOUT;
use crate::{Role, ShardControl, ShardWriter};
use buffa::Message;
use oxia_proto::io::oxia::proto::v1::{GetRequest, KeyComparisonType, Status};
use oxia_proto::proto::__buffa::oneof::{control_request, log_entry_value};
use oxia_rt::spawn;
use std::time::Duration;

use crate::state::leader::session::tests::{close_session, create_session};
use oxia_ds_db::tests::{CapturedLogs, commit_offset, get_value, put, puts, write_entry};
use oxia_ds_db::{DatabaseReader, Rejection};

use super::fixtures::simulate;
use super::requests::{
    become_leader, entries, freeze, head, new_term, read_all, read_value, write,
};
use crate::error::ShardError;
use buffa::EnumValue;
use oxia_proto::proto::LogEntryValue;
use oxia_proto::replication::Feature;
use std::cell::{Cell, RefCell};
use std::rc::Rc;

#[compio::test]
async fn test_leader_controller_write() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();

        for (key, version_id) in [("a", 0), ("b", 1)] {
            let response = write(&lc, key).await.unwrap();
            assert_eq!(response.puts.len(), 1);
            let put = &response.puts[0];
            assert_eq!(put.status, Status::OK);
            let version = put.version.as_option().unwrap();
            assert_eq!(version.version_id, version_id);
            assert_ne!(version.created_timestamp, 0);
            assert_eq!(version.created_timestamp, version.modified_timestamp);
        }
        for key in ["a", "b"] {
            let found = read_all(&lc, vec![get_value(key)]).await.unwrap();
            assert_eq!(found.len(), 1);
            assert_eq!(found[0].status, Status::OK, "{key}");
            assert_eq!(found[0].value.as_deref(), Some(key.as_bytes()));
        }
        assert_eq!(lc.applied_offset().await, 1);

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 1));
        assert_eq!(lc.settled_role().await, Role::Fenced);
        let err = write(&lc, "c").await.unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_rejected_write() {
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
        let higher = GetRequest {
            key: "s-".into(),
            comparison_type: KeyComparisonType::HIGHER.into(),
            ..GetRequest::default()
        };
        let results = read_all(&lc, vec![get_value("b"), higher]).await.unwrap();
        assert_eq!(results[0].status, Status::OK);
        assert_eq!(results[0].value.as_deref(), Some(&b"b"[..]));
        assert_eq!(
            results[1].key.as_deref(),
            Some(&b"s-00000000000000000001-00000000000000000001"[..])
        );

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
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_write_larger_than_wal_segment() {
    simulate(async |env| {
        let env = env.with_segment_size(128 * 1024);
        // The record of an entry has a header of 12 bytes
        let largest = 128 * 1024 - 12;
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let large = || puts(vec![put("large", vec![0; 256 * 1024])]);

        for key in ["a", "b"] {
            let err = lc.write_and_wait(large()).await.unwrap_err();
            assert!(
                matches!(err, ShardError::EntryTooLarge { max, .. } if max == largest),
                "{err}"
            );
            assert!(
                err.to_string()
                    .ends_with(": invalid argument: entry too large"),
                "{err}"
            );
            assert_eq!(write(&lc, key).await.unwrap().puts[0].status, Status::OK);
        }
        let gets = vec![
            GetRequest {
                key: "large".into(),
                ..GetRequest::default()
            },
            get_value("a"),
            get_value("b"),
        ];
        let results = read_all(&lc, gets).await.unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].status, Status::KEY_NOT_FOUND);
        assert_eq!(results[1].value.as_deref(), Some(&b"a"[..]));
        assert_eq!(results[2].value.as_deref(), Some(&b"b"[..]));

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 1));
        lc.close().await;
    })
    .await;
}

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

#[compio::test]
async fn test_leader_controller_concurrent_proposals_and_state_changes() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let done = Rc::new(Cell::new(false));
        let acked = Rc::new(RefCell::new(Vec::new()));
        let mut tasks = Vec::new();
        for writer in 0..8 {
            let (lc, done, acked) = (lc.clone(), Rc::clone(&done), Rc::clone(&acked));
            tasks.push(spawn(async move {
                for i in 0.. {
                    if done.get() {
                        break;
                    }
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                    let key = format!("{writer}-{i:07}");
                    match lc.write_and_wait(puts(vec![put(&key, &key)])).await {
                        Ok(response) => {
                            assert_eq!(response.puts[0].status, Status::OK);
                            acked.borrow_mut().push(key);
                        }
                        Err(err) => assert_proposal_error(&err),
                    }
                }
            }));
        }
        tasks.push(spawn({
            let (lc, done) = (lc.clone(), Rc::clone(&done));
            async move {
                while !done.get() {
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                    let timeout = MIN_SESSION_TIMEOUT.as_millis() as u32;
                    match create_session(&lc, timeout).await {
                        Ok(session) => {
                            if let Err(err) = close_session(&lc, session).await
                                && !matches!(err, ShardError::SessionNotFound)
                            {
                                assert_proposal_error(&err);
                            }
                        }
                        Err(err) => assert_proposal_error(&err),
                    }
                }
            }
        }));
        for reader in 0..4 {
            let (lc, done, acked) = (lc.clone(), Rc::clone(&done), Rc::clone(&acked));
            tasks.push(spawn(async move {
                for i in reader.. {
                    if done.get() {
                        break;
                    }
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                    let key = {
                        let acked = acked.borrow();
                        if acked.is_empty() {
                            continue;
                        }
                        acked[i * 7919 % acked.len()].clone()
                    };
                    let get = GetRequest {
                        key: key.as_bytes().to_vec(),
                        include_value: true,
                        ..GetRequest::default()
                    };
                    match read_all(&lc, vec![get]).await {
                        Ok(results) => {
                            assert_eq!(results.len(), 1);
                            assert_eq!(results[0].status, Status::OK, "{key}");
                            assert_eq!(results[0].value.as_deref(), Some(key.as_bytes()));
                        }
                        Err(err) => assert!(matches!(err, ShardError::NotLeader { .. }), "{err}"),
                    }
                }
            }));
        }
        tasks.push(spawn({
            let (lc, done) = (lc.clone(), Rc::clone(&done));
            async move {
                while !done.get() {
                    lc.get_status().await.unwrap();
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                }
            }
        }));

        let mut heads = Vec::new();
        let mut term = 1;
        for round in 0..50 {
            oxia_rt::sleep(Duration::from_millis(round % 7 * 3)).await;
            if round % 2 == 0 {
                let frozen = freeze(&lc, term, true).await.unwrap();
                oxia_rt::sleep(Duration::from_millis(1)).await;
                assert_eq!(lc.get_status().await.unwrap().head_offset, frozen);
                freeze(&lc, term, false).await.unwrap();
            }
            term += 1;
            let response = new_term(&lc, term).await.unwrap();
            heads.push((term, head(&response)));
            become_leader(&lc, term, 1, &[]).await.unwrap();
        }
        done.set(true);
        for task in tasks {
            task.await.unwrap();
        }

        let acked = acked.borrow().clone();
        assert!(!acked.is_empty());
        for key in &acked {
            assert_eq!(read_value(&lc, key).await, Some(key.as_bytes().to_vec()));
        }
        let entries = entries(&lc).await;
        for (term, (_, head_offset)) in heads {
            for entry in entries.iter().filter(|entry| entry.offset > head_offset) {
                assert!(
                    entry.term >= term,
                    "{entry:?} after the head of term {term}"
                );
            }
        }
        lc.close().await;
    })
    .await;
}

fn assert_proposal_error(err: &ShardError) {
    assert!(
        matches!(
            err,
            ShardError::NotLeader { .. } | ShardError::EntryNotApplied { .. }
        ),
        "{err}"
    );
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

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

use crate::controller::lead::session_manager::MIN_SESSION_TIMEOUT;
use crate::controller::term::Role;
use crate::wal::{ShardLog, set_committed};
use buffa::Message;
use oxia_proto::io::oxia::proto::v1::{GetRequest, KeyComparisonType, Status};
use oxia_proto::proto::__buffa::oneof::{control_request, log_entry_value};
use std::time::Duration;

use crate::controller::lead::session_manager::tests::{close_session, create_session};
use crate::controller::statemachine::tests::write_entry;
use oxia_db::Rejection;
use oxia_db::tests::{get_value, put, puts};

use super::fixtures::simulate;
use super::requests::{
    become_leader, capture_logs, entries, freeze, head, new_term, new_term_with_features, read_all,
    read_value, write,
};
use crate::controller::lead::leader_controller::log::write_entry_value;
use crate::error::SessionError;
use crate::error::{LeaderError, WalError};
use buffa::EnumValue;
use oxia_db::DbError;
use oxia_proto::proto::LogEntryValue;
use oxia_proto::replication::Feature;
use oxia_proto::replication::LogEntry;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use tokio::sync::oneshot;

#[test]
fn test_leader_controller_write() {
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
        assert_eq!(lc.applied_offset.get(), 1);

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 1));
        assert_eq!(lc.role(), Role::Fenced);
        let err = write(&lc, "c").await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        lc.close().await.unwrap();
    });
}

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

        let err = lc.write(sequential_put(&[1])).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::Db(DbError::WriteRejected(Rejection::InvalidSequentialKey(_)))
            ),
            "{err}"
        );
        assert_eq!(lc.db().unwrap().read_commit_offset().await.unwrap(), 4);
        assert_eq!(lc.applied_offset.get(), 4);
        write(&lc, "c").await.unwrap();
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_write_larger_than_wal_segment() {
    simulate(async |env| {
        let env = env.with_segment_size(128 * 1024);
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let large = || puts(vec![put("large", vec![0; 256 * 1024])]);

        for key in ["a", "b"] {
            let err = lc.write(large()).await.unwrap_err();
            assert!(
                matches!(err, LeaderError::EntryTooLarge { max, .. } if max == lc.max_entry_size),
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
        assert!(lc.db().unwrap().features().contains(checksum));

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
        assert_eq!(lc.applied_offset.get(), 9);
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
        drop(lc.propose_write(puts(vec![put("a", "a")])).await.unwrap());
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(lc.commit_offset(), 0);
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
        let propose = |key| lc.propose_write(puts(vec![put(key, key)]));
        let (first, second) = (propose("a").await.unwrap(), propose("b").await.unwrap());
        first.await.unwrap();
        let third = propose("c").await.unwrap();
        // The task that makes them durable hasn't taken them yet
        let queued = format!(
            "{:?}",
            lc.state.borrow().leading.as_ref().unwrap().proposals
        );
        assert!(queued.contains("Appended"), "{queued}");
        let answered = env.runtime.timeout(Duration::from_secs(1), second).await;
        assert!(matches!(answered, Ok(Ok(_))));
        third.await.unwrap();
        lc.close().await.unwrap();
    });
}

/// A write that fails at each operation of the log, as it rolls its segment
/// The entries that the term ended before applying fail. Not in the Go tests.
#[test]
fn test_leader_controller_new_term_fails_the_entries_not_applied() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (answer, answered) = oneshot::channel();
        let request = write_entry_value(puts(vec![put("a", "0")]));
        lc.propose(|_| request, Some(answer)).await.unwrap();
        new_term(&lc, 2).await.unwrap();
        let err = answered.await.unwrap().unwrap_err();
        assert!(
            matches!(err, LeaderError::NotApplied { offset: 0 }),
            "{err}"
        );
        lc.close().await.unwrap();
    });
}

/// Not in the Go tests.
#[test]
fn test_leader_controller_propose_record_checksum() {
    simulate(async |env| {
        let lc = env.open().await;
        let checksum = [Feature::FEATURE_DB_CHECKSUM];
        new_term_with_features(&lc, 1, &checksum).await;
        become_leader(&lc, 1, 1, &checksum).await.unwrap();
        write(&lc, "a").await.unwrap();
        let db = lc.db().unwrap();
        let before = db.checksum();
        assert!(!before.is_zero());

        lc.propose_record_checksum().await;
        let entries = entries(&lc).await;
        let last = entries.last().unwrap();
        let value = LogEntryValue::decode_from_slice(&last.value).unwrap();
        let Some(log_entry_value::Value::ControlRequest(request)) = value.value else {
            panic!("{value:?}");
        };
        assert!(matches!(
            request.value,
            Some(control_request::Value::RecordChecksum(_))
        ));
        assert_eq!(db.read_commit_offset().await.unwrap(), last.offset);
        assert_eq!(db.checksum(), before);
        drop(db);
        lc.close().await.unwrap();
    });
}

/// Not in the Go tests.
#[test]
fn test_leader_controller_propose_record_checksum_logs_a_failure() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let lc = env.open().await;
            new_term(&lc, 1).await.unwrap();
            lc.propose_record_checksum().await;
            lc.close().await.unwrap();
        });
    });
    assert!(
        logs.iter().any(|line| line
            == "WARN oxia_dsdp::controller::lead::leader_controller::write: Failed to record \
                checksum namespace=\"default\" shard=1 term=1 error=oxia: node is not leader"),
        "{logs:#?}"
    );
}

#[test]
fn test_leader_controller_concurrent_proposals_and_state_changes() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let done = Rc::new(Cell::new(false));
        let acked = Rc::new(RefCell::new(Vec::new()));
        let mut tasks = Vec::new();
        for writer in 0..8 {
            let (lc, done, acked) = (Rc::clone(&lc), Rc::clone(&done), Rc::clone(&acked));
            let runtime = env.runtime.clone();
            tasks.push(env.runtime.spawn(async move {
                for i in 0.. {
                    if done.get() {
                        break;
                    }
                    runtime.sleep(Duration::from_millis(1)).await;
                    let key = format!("{writer}-{i:07}");
                    match lc.write(puts(vec![put(&key, &key)])).await {
                        Ok(response) => {
                            assert_eq!(response.puts[0].status, Status::OK);
                            acked.borrow_mut().push(key);
                        }
                        Err(err) => assert_proposal_error(&err),
                    }
                }
            }));
        }
        tasks.push(env.runtime.spawn({
            let (lc, done, runtime) = (Rc::clone(&lc), Rc::clone(&done), env.runtime.clone());
            async move {
                while !done.get() {
                    runtime.sleep(Duration::from_millis(1)).await;
                    let timeout = MIN_SESSION_TIMEOUT.as_millis() as u32;
                    match create_session(&lc, timeout).await {
                        Ok(session) => {
                            if let Err(err) = close_session(&lc, session).await
                                && !matches!(
                                    err,
                                    LeaderError::Session(SessionError::SessionNotFound)
                                )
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
            let (lc, done, acked) = (Rc::clone(&lc), Rc::clone(&done), Rc::clone(&acked));
            let runtime = env.runtime.clone();
            tasks.push(env.runtime.spawn(async move {
                for i in reader.. {
                    if done.get() {
                        break;
                    }
                    runtime.sleep(Duration::from_millis(1)).await;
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
                        Err(err) => assert!(matches!(err, LeaderError::NotLeader), "{err}"),
                    }
                }
            }));
        }
        tasks.push(env.runtime.spawn({
            let (lc, done, runtime) = (Rc::clone(&lc), Rc::clone(&done), env.runtime.clone());
            async move {
                while !done.get() {
                    lc.get_status().await;
                    runtime.sleep(Duration::from_millis(1)).await;
                }
            }
        }));

        let mut heads = Vec::new();
        let mut term = 1;
        for round in 0..50 {
            env.runtime
                .sleep(Duration::from_millis(round % 7 * 3))
                .await;
            if round % 2 == 0 {
                let frozen = freeze(&lc, term, true).await.unwrap();
                env.runtime.sleep(Duration::from_millis(1)).await;
                assert_eq!(lc.get_status().await.head_offset, frozen);
                freeze(&lc, term, false).await.unwrap();
            }
            term += 1;
            let response = new_term(&lc, term).await.unwrap();
            heads.push((term, head(&response)));
            become_leader(&lc, term, 1, &[]).await.unwrap();
        }
        done.set(true);
        for task in tasks {
            task.await;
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
        lc.close().await.unwrap();
    });
}

fn assert_proposal_error(err: &LeaderError) {
    assert!(
        matches!(err, LeaderError::NotLeader | LeaderError::NotApplied { .. }),
        "{err}"
    );
}

/// An append that the log puts at another offset than its entry's, as after a
/// failed append, fails its write, and the log drops it and the entries after
/// it: the next write takes its offset. Not in the Go tests.
#[test]
fn test_leader_controller_write_rewinds_after_a_misplaced_append() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        let next = lc.wal.head_offset();
        let stray = LogEntry {
            term: 1,
            offset: next,
            value: b"stray".to_vec(),
            ..LogEntry::default()
        };
        lc.wal.append_entry(&stray, &mut Vec::new()).await.unwrap();

        let err = write(&lc, "b").await.unwrap_err();
        assert!(
            matches!(err, LeaderError::Wal(WalError::Misplaced { expected, actual })
                if expected == next && actual == next + 1),
            "{err}"
        );
        // The write fails before the log drops its entry
        env.eventually(|| lc.rewinds() == 1).await;
        assert_eq!(lc.wal.last_offset(), next - 1);

        write(&lc, "c").await.unwrap();
        assert_eq!(lc.wal.last_offset(), next);
        assert_eq!(lc.commit_offset(), next);
        assert_eq!(read_value(&lc, "c").await, Some(b"c".to_vec()));
        lc.close().await.unwrap();
    });
}

/// A proposal that no client waits for, as the leader's own, is dropped with
/// the others when the log puts it at another offset. Not in the Go tests.
#[test]
fn test_leader_controller_rewind_drops_a_proposal_without_a_client() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        let next = lc.wal.head_offset();
        let stray = LogEntry {
            term: 1,
            offset: next,
            value: b"stray".to_vec(),
            ..LogEntry::default()
        };
        lc.wal.append_entry(&stray, &mut Vec::new()).await.unwrap();

        let value = write_entry_value(puts(vec![put("b", "b")]));
        lc.propose(|_| value, None).await.unwrap();
        env.eventually(|| lc.rewinds() == 1).await;
        assert_eq!(lc.wal.last_offset(), next - 1);
        write(&lc, "c").await.unwrap();
        assert_eq!(read_value(&lc, "b").await, None);
        lc.close().await.unwrap();
    });
}

/// The writes that the log fails to append fail with its error, as when the
/// log is closed under the leader. Not in the Go tests.
#[test]
fn test_leader_controller_write_fails_when_the_wal_append_fails() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let rewinds = lc.rewinds();
        lc.wal.clone().close().await.unwrap();
        let err = write(&lc, "a").await.unwrap_err();
        assert!(
            matches!(err, LeaderError::Wal(WalError::Log(fanwal::Error::Closed))),
            "{err}"
        );
        let err = lc.wait_proposed(rewinds).await.unwrap_err();
        assert!(matches!(err, LeaderError::Rewinding), "{err}");
        let _ = lc.close().await;
    });
}

/// The writes appended after one that fails are dropped with it, and fail:
/// their clients write again.
#[test]
fn test_leader_controller_rewind_drops_the_writes_after_a_failed_append() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.close_log().await;
        let propose = |key| lc.propose_write(puts(vec![put(key, key)]));
        let first = propose("a").await.unwrap();
        let second = propose("b").await.unwrap();
        let third = propose("c").await.unwrap();
        let err = first.await.unwrap_err();
        assert!(matches!(err, LeaderError::Wal(_)), "{err}");
        for later in [second.await, third.await] {
            let err = later.unwrap_err();
            assert!(matches!(err, LeaderError::Rewinding), "{err}");
        }
        let _ = lc.close().await;
    });
}

/// No proposal is appended while the log drops the entries after a failed
/// append.
#[test]
fn test_leader_controller_refuses_proposals_while_rewinding() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let proposals = {
            let state = lc.state.borrow();
            Rc::clone(&state.leading.as_ref().unwrap().proposals)
        };
        proposals.set_rewinding(true);
        let err = write(&lc, "a").await.unwrap_err();
        assert!(matches!(err, LeaderError::Rewinding), "{err}");
        assert_eq!(
            err.to_string(),
            "the log is dropping the entries after a failed append: oxia: resource unavailable"
        );
        proposals.set_rewinding(false);
        write(&lc, "a").await.unwrap();
        let appended = format!("{:?}", proposals);
        assert!(appended.contains("Proposals"), "{appended}");
        lc.close().await.unwrap();
    });
}

/// A rewind that would drop an entry that a quorum committed fails, and is
/// logged: the log keeps the entry.
#[test]
fn test_leader_controller_rewind_logs_a_truncation_below_the_commit_offset() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            let next = lc.wal.head_offset();
            let stray = LogEntry {
                term: 1,
                offset: next,
                value: b"stray".to_vec(),
                ..LogEntry::default()
            };
            lc.wal.append_entry(&stray, &mut Vec::new()).await.unwrap();
            set_committed(&lc.quorum, next);
            let err = write(&lc, "b").await.unwrap_err();
            assert!(matches!(err, LeaderError::Wal(_)), "{err}");
            env.eventually(|| lc.rewinds() == 1).await;
            // The stray entry and the misplaced one stay
            assert_eq!(lc.wal.last_offset(), next + 1);
            let _ = lc.close().await;
        });
    });
    let failed = "Failed to drop the entries after a failed append";
    assert!(logs.iter().any(|line| line.contains(failed)), "{logs:#?}");
}

/// A wait for an entry that the term ends before it is durable fails.
#[test]
fn test_leader_controller_wait_proposed_fails_once_the_term_ends() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (tracker, proposals) = {
            let state = lc.state.borrow();
            let leading = state.leading.as_ref().unwrap();
            (Rc::clone(&leading.tracker), Rc::clone(&leading.proposals))
        };
        let _pending = tracker.next_offset();
        proposals.close();
        let err = lc.wait_proposed(lc.rewinds()).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        let _ = lc.close().await;
    });
}

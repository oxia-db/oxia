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

//! The tests of the recovery of the shard from its log.

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::PutRequest;
use std::future::ready;
use std::time::Duration;

use crate::controller::lead::session_manager::tests::{close_session, create_session};
use oxia_db::tests::{put, puts};

use super::fixtures::{Env, Lc, for_each_failing_op, simulate};
use super::requests::{
    add_follower, become_leader, become_leader_request, head, new_term, read_value, write,
};
use crate::controller::lead::leader_controller::error::LeaderError;
use buffa::MessageView;
use oxia_db::INVALID_TERM;
use oxia_key::compare::Encoder;
use oxia_proto::replication::{BecomeLeaderRequestView, Feature, LogEntry, ServingStatus};
use oxia_wal::{self as wal, INVALID_OFFSET, WalError};

#[test]
fn test_leader_controller_crash_after_wal_trim() {
    simulate(async |env| {
        let env = Env {
            wal: wal::Factory::new(env.fs.clone(), env.runtime.clone(), trimmed_wal_options()),
            ..env
        };
        let lc = env.leader(1).await;
        let value = "v".repeat(500);
        for i in 0..20 {
            lc.write(puts(vec![put(format!("key-{i:02}"), &value)]))
                .await
                .unwrap();
        }
        // Every entry is past the retention a millisecond after its write
        env.eventually(|| lc.wal.first_offset() == 19).await;

        env.fs.crash();
        std::mem::forget(lc);
        let env = env.cold();
        let env = Env {
            wal: wal::Factory::new(env.fs.clone(), env.runtime.clone(), trimmed_wal_options()),
            ..env
        };
        let lc = env.open().await;
        assert!(lc.wal.first_offset() > 0);
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        for i in 0..20 {
            let key = format!("key-{i:02}");
            assert_eq!(
                read_value(&lc, &key).await,
                Some(value.as_bytes().to_vec()),
                "{key}"
            );
        }
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_wal_recovery_with_corrupted_entry() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        for i in 0..3 {
            write(&lc, &format!("key-{i}")).await.unwrap();
        }
        let entry = LogEntry {
            term: 1,
            offset: 3,
            value: b"value".to_vec(),
            ..LogEntry::default()
        };
        lc.wal.append(&entry).await.unwrap();
        lc.close().await.unwrap();

        env.corrupt_wal_entry(3).await;
        let lc = env.open().await;
        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 2));
        lc.close().await.unwrap();

        env.corrupt_wal_entry(1).await;
        let Err(err) = env.try_open().await else {
            panic!("the open succeeded");
        };
        assert!(
            matches!(err, LeaderError::Wal(WalError::Recovery { .. })),
            "{err}"
        );
        env.open_db().await.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_wal_or_the_database_cant_be_read() {
    let (mut wal_errors, mut db_errors) = (0, 0);
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            for _ in 0..300 {
                create_session(&lc, 60_000).await.unwrap();
            }
            new_term(&lc, 2).await.unwrap();
            lc.close().await.unwrap();
            let env = env.cold();
            let lc = env.open().await;

            let (led, failed) = env
                .failing_at(n, async || become_leader(&lc, 2, 1, &[]).await)
                .await;
            match led {
                Ok(()) => assert_eq!(lc.status(), ServingStatus::LEADER),
                Err(LeaderError::Wal(_)) => wal_errors += 1,
                Err(LeaderError::Db(_)) => db_errors += 1,
                Err(err) => panic!("{err}"),
            }
            if lc.status() != ServingStatus::LEADER {
                assert_released(&lc);
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(wal_errors > 0);
    assert!(db_errors > 0);
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_wal_entries_cant_be_read() {
    let mut errors = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            env.append_writes(0..3).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();

            let (led, failed) = env
                .failing_at(n, async || become_leader(&lc, 2, 1, &[]).await)
                .await;
            if let Err(err) = led {
                assert!(matches!(err, LeaderError::Wal(_)), "{err}");
                assert_released(&lc);
                errors += 1;
            } else {
                assert_eq!(read_value(&lc, "key-2").await, Some(b"v".to_vec()));
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(errors > 0);
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_feature_enable_fails_to_append() {
    let mut errors = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.open().await;
            new_term(&lc, 1).await.unwrap();

            let checksum = [Feature::FEATURE_DB_CHECKSUM];
            let (led, failed) = env
                .failing_at(n, async || become_leader(&lc, 1, 1, &checksum).await)
                .await;
            if let Err(err) = led {
                assert!(matches!(err, LeaderError::Wal(_)), "{err}");
                assert_released(&lc);
                assert!(!lc.is_feature_enabled(Feature::FEATURE_DB_CHECKSUM));
                errors += 1;
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(errors > 0);
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_term_entry_cant_be_appended() {
    let mut errors = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            env.append_writes(0..1).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            let entries_before = lc.wal.last_offset();

            let (led, failed) = env
                .failing_at(n, async || become_leader(&lc, 2, 1, &[]).await)
                .await;
            if let Err(err) = led {
                assert!(matches!(err, LeaderError::Wal(_)), "{err}");
                assert_eq!(lc.status(), ServingStatus::FENCED);
                if lc.wal.last_offset() == entries_before {
                    errors += 1;
                }
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(errors > 0);
}

#[test]
fn test_leader_controller_become_leader_releases_the_term_it_fails_to_lead() {
    simulate(async |env| {
        env.append_writes(0..1).await;
        env.rpc.manual_acks.set(true);
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        let request =
            become_leader_request(2, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]).encode_to_vec();
        let err = lc
            .become_leader(
                &BecomeLeaderRequestView::decode_view(&request).unwrap(),
                ready(()),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::Cancelled), "{err}");
        assert_released(&lc);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_keeps_the_orphaned_ephemerals_when_their_delete_fails() {
    let mut kept = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.open_with(Encoder::Natural).await;
            new_term(&lc, 1).await.unwrap();
            become_leader(&lc, 1, 1, &[]).await.unwrap();
            let session = create_session(&lc, 60_000).await.unwrap();
            let ephemeral = PutRequest {
                session_id: Some(session),
                ..put("a", "a")
            };
            lc.write(puts(vec![ephemeral])).await.unwrap();
            close_session(&lc, session).await.unwrap();
            assert!(lc.value_of(b"a").await.is_some());
            new_term(&lc, 2).await.unwrap();

            let (led, failed) = env
                .failing_at(n, async || become_leader(&lc, 2, 1, &[]).await)
                .await;
            if led.is_ok() {
                // The task that syncs the proposals tries again: it fails too
                let (ops, synced) = (env.fs.ops(), lc.wal.last_offset());
                env.fs.fail_at(1);
                env.runtime.sleep(Duration::from_secs(1)).await;
                env.fs.stop_failing();
                let tried_again = env.fs.ops() - ops;
                if lc.value_of(b"a").await.is_some() {
                    kept += 1;
                    assert_eq!((tried_again, lc.wal.last_offset()), (1, synced));
                    assert_eq!(lc.status(), ServingStatus::LEADER);
                    new_term(&lc, 3).await.unwrap();
                    become_leader(&lc, 3, 1, &[]).await.unwrap();
                    env.runtime.sleep(Duration::from_secs(1)).await;
                    assert!(lc.value_of(b"a").await.is_none());
                }
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(kept > 0);
}

#[test]
fn test_leader_controller_add_follower_fails_when_the_wal_cant_be_read() {
    let mut errors = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.leader_with_term_history().await;
            lc.close().await.unwrap();
            let lc = env.open().await;
            new_term(&lc, 3).await.unwrap();
            become_leader(&lc, 3, 2, &[]).await.unwrap();

            let (added, failed) = env
                .failing_at(n, async || add_follower(&lc, 3, "f1", (1, 1), None).await)
                .await;
            if let Err(err) = added {
                assert!(matches!(err, LeaderError::Wal(_)), "{err}");
                assert!(env.rpc.truncates.borrow().is_empty());
                assert!(lc.state.borrow().followers.is_empty());
                errors += 1;
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(errors > 0);
}

fn trimmed_wal_options() -> wal::FactoryOptions {
    wal::FactoryOptions {
        base_dir: "wal".into(),
        log: wal::Options {
            segment_size: 4 * 1024,
            sync_data: true,
        },
        trimmer: wal::TrimmerOptions {
            retention: Duration::from_millis(1),
            check_interval: Duration::from_millis(10),
        },
    }
}

fn assert_released(lc: &Lc) {
    assert_eq!(lc.status(), ServingStatus::FENCED);
    let state = lc.state.borrow();
    assert!(state.leading.is_none());
    assert!(state.followers.is_empty());
    assert!(state.observers.is_empty());
}

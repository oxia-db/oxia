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

use std::future::ready;
use std::time::Duration;

use crate::controller::lead::session_manager::tests::create_session;
use crate::controller::term::Role;
use oxia_db::tests::{put, puts};

use super::fixtures::{Env, Lc, for_each_failing_op, simulate, trimming_wal_factory};
use super::requests::{
    add_follower, become_leader, become_leader_request, head, new_term, read_value, write,
};
use crate::controller::lead::leader_controller::error::LeaderError;
use oxia_db::INVALID_TERM;
use oxia_proto::replication::{Feature, LogEntry};
use oxia_wal::{self as wal, INVALID_OFFSET, WalError};

#[test]
fn test_leader_controller_crash_after_wal_trim() {
    simulate(async |env| {
        let env = Env {
            wal: trimmed_wal(&env),
            ..env
        };
        let lc = env.leader(1).await;
        let value = "v".repeat(500);
        // Every entry is past the retention a millisecond after its write: a
        // roll-over trims the segments before it once their entries are applied
        let mut keys = 0;
        while lc.wal.first_offset() <= 0 {
            assert!(keys < 1000, "the log isn't trimmed");
            lc.write(puts(vec![put(format!("key-{keys:04}"), &value)]))
                .await
                .unwrap();
            keys += 1;
        }

        env.fs.crash();
        std::mem::forget(lc);
        let env = env.cold();
        let env = Env {
            wal: trimmed_wal(&env),
            ..env
        };
        let lc = env.open().await;
        assert!(lc.wal.first_offset() > 0);
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        for i in 0..keys {
            let key = format!("key-{i:04}");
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
            matches!(err, LeaderError::Wal(WalError::Corrupt { .. })),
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
                Ok(()) => assert_eq!(lc.role(), Role::Leader),
                Err(LeaderError::Wal(_)) => wal_errors += 1,
                Err(LeaderError::Db(_)) => db_errors += 1,
                Err(err) => panic!("{err}"),
            }
            if lc.role() != Role::Leader {
                assert_released(&lc);
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert_eq!(wal_errors, 0);
    assert!(db_errors > 0);
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_wal_entries_cant_be_read() {
    simulate(async |env| {
        env.append_writes(0..3).await;
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        lc.wal.close().await.unwrap();
        let err = become_leader(&lc, 2, 1, &[]).await.unwrap_err();
        assert!(matches!(err, LeaderError::Wal(_)), "{err}");
        assert_released(&lc);
        let _ = lc.close().await;
    });
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_feature_enable_fails_to_append() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        lc.wal.close().await.unwrap();
        let err = become_leader(&lc, 1, 1, &[Feature::FEATURE_DB_CHECKSUM])
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::Wal(_)), "{err}");
        assert_released(&lc);
        assert!(!lc.is_feature_enabled(Feature::FEATURE_DB_CHECKSUM));
        let _ = lc.close().await;
    });
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_term_entry_cant_be_appended() {
    simulate(async |env| {
        env.append_writes(0..1).await;
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        let entries_before = lc.wal.last_offset();
        lc.wal.close().await.unwrap();
        let err = become_leader(&lc, 2, 1, &[]).await.unwrap_err();
        assert!(matches!(err, LeaderError::Wal(_)), "{err}");
        assert_eq!(lc.role(), Role::Fenced);
        assert_eq!(lc.wal.last_offset(), entries_before);
        let _ = lc.close().await;
    });
}

#[test]
fn test_leader_controller_become_leader_releases_the_term_it_fails_to_lead() {
    simulate(async |env| {
        env.append_writes(0..1).await;
        env.rpc.manual_acks.set(true);
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        let leadership = become_leader_request(2, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]);
        let err = lc.become_leader(&leadership, ready(())).await.unwrap_err();
        assert!(matches!(err, LeaderError::Cancelled), "{err}");
        assert_released(&lc);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_fails_when_the_wal_cant_be_read() {
    simulate(async |env| {
        let lc = env.leader_with_term_history().await;
        lc.close().await.unwrap();
        let lc = env.open().await;
        new_term(&lc, 3).await.unwrap();
        become_leader(&lc, 3, 2, &[]).await.unwrap();
        lc.wal.close().await.unwrap();
        let err = add_follower(&lc, 3, "f1", (1, 1), None).await.unwrap_err();
        assert!(matches!(err, LeaderError::Wal(_)), "{err}");
        assert!(env.rpc.truncates.borrow().is_empty());
        assert!(lc.state.borrow().followers.is_empty());
        let _ = lc.close().await;
    });
}

fn trimmed_wal(env: &Env) -> wal::Factory {
    trimming_wal_factory(&env.runtime, env.wal_dir.path(), Duration::from_millis(1))
}

fn assert_released(lc: &Lc) {
    assert_eq!(lc.role(), Role::Fenced);
    let state = lc.state.borrow();
    assert!(state.leading.is_none());
    assert!(state.followers.is_empty());
    assert!(state.observers.is_empty());
}

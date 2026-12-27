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

use crate::Role;
use crate::log::tests::append;
use oxia_db::tests::{put, puts, write_entry};

use super::fixtures::{Env, Lc, NAMESPACE, simulate};
use super::requests::{
    become_leader, become_leader_request, become_leader_with, give_up_on, head, new_term, write,
};
use crate::error::ShardError;
use buffa::Message;
use oxia_db::{Database, DbError, INVALID_OFFSET, INVALID_TERM};
use oxia_proto::replication::LogEntry;

/// A damaged entry past the commit offset of the database is a write that a
/// crash cut short: the recovery discards it. One up to it fails the open.
#[compio::test]
async fn test_leader_controller_wal_recovery_with_corrupted_entry() {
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
        append(&lc.wal().await, &entry).await.unwrap();
        lc.close().await;

        env.corrupt_wal_entry(3).await;
        let lc = env.open().await;
        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 2));
        lc.close().await;

        env.corrupt_wal_entry(1).await;
        let Err(err) = env.try_open().await else {
            panic!("the open succeeded");
        };
        assert!(
            matches!(err, ShardError::LogFailed(fanwal::Error::Corrupt { .. })),
            "{err}"
        );
        env.open_db().await.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_become_leader_releases_the_term_it_fails_to_lead() {
    simulate(async |env| {
        env.append_writes(0..1).await;
        env.replication_provider.manual_acks.set(true);
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        let leadership = become_leader_request(2, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]);
        give_up_on(become_leader_with(&lc, &leadership)).await;
        assert_released(&env, &lc).await;
        lc.close().await;
    })
    .await;
}

/// A member that fails to become the leader ends its parts, and stays fenced.
async fn assert_released(env: &Env, lc: &Lc) {
    assert_eq!(lc.settled_role().await, Role::Fenced);
    assert_eq!(env.replication_provider.open.get(), 0);
}

/// A member doesn't lead with an entry at another offset than its own, rather than apply it
/// there: a log written before the log refused such an append can hold one, after an
/// append that failed and a crash. Not in the Go tests.
#[compio::test]
async fn test_leader_controller_become_leader_fails_on_a_misplaced_entry() {
    simulate(async |env| {
        let wal = env.open_wal(NAMESPACE).await;
        let entry = write_entry(7, puts(vec![put("a", "0")]));
        wal.append(0, &entry.encode_to_vec()).await.unwrap();
        wal.close().await.unwrap();

        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let err = become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::DatabaseFailed(DbError::OutOfOrder {
                    expected: 0,
                    actual: 7
                })
            ),
            "{err}"
        );
        assert_eq!(lc.applied_offset().await, INVALID_OFFSET);
        lc.close().await;
    })
    .await;
}

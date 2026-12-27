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

//! The tests of what the logs of two members have in common.

use super::*;
use crate::log::tests::{
    NAMESPACE, SEGMENT_SIZE, append_all, entry, entry_id, log_config_with, open_log, run,
};
use crate::replication::tests::FakeReplicationProvider;
use crate::state::leader::quorum::{FollowerHead, Observer, Proposal, ProposalWriter};
use crate::state::leader::tests::{Env, SHARD, capture_logs_at, simulate};
use crate::state::{CommitOffset, now_millis};
use crate::tests::files::{close_files, record_term};
use oxia_db::tests::write_entry;
use oxia_db::{Database, Db, Term, TermConfig};
use oxia_proto::io::oxia::proto::v1::WriteRequest;
use oxia_proto::replication::Feature;
use oxia_proto::replication::LogEntry;
use roble::sim::SimFs;

/// The highest entry of a term is found by a binary search on the terms,
/// which never go down.
#[compio::test]
async fn test_highest_entry_of_term() {
    run("terms", async |dir| {
        let config = log_config_with(&dir, SEGMENT_SIZE);
        let opened = open_log(&config, NAMESPACE, 0, INVALID_OFFSET).await;
        let log = opened.unwrap();
        let of_none = highest_entry_of_term(log.reader(), 1).await.unwrap();
        assert_eq!(of_none, entry_id(INVALID_TERM, INVALID_OFFSET));

        let terms = [1, 1, 1, 3, 3, 4, 7, 7, 7, 7];
        let entries = terms.iter().zip(0..).map(|(&t, o)| entry(t, o, 10));
        append_all(log.wal(), entries).await;
        for (term, expected) in [
            (0, entry_id(INVALID_TERM, INVALID_OFFSET)),
            (1, entry_id(1, 2)),
            (2, entry_id(1, 2)),
            (3, entry_id(3, 4)),
            (4, entry_id(4, 5)),
            (6, entry_id(4, 5)),
            (7, entry_id(7, 9)),
            (8, entry_id(7, 9)),
        ] {
            let highest = highest_entry_of_term(log.reader(), term).await.unwrap();
            assert_eq!(highest, expected, "{term}");
        }
        log.close().await.unwrap();
    })
    .await;
}

/// An entry that isn't a `LogEntry` has no term.
#[compio::test]
async fn test_highest_entry_of_term_fails_on_an_undecodable_entry() {
    run("undecodable-term", async |dir| {
        let config = log_config_with(&dir, SEGMENT_SIZE);
        let opened = open_log(&config, NAMESPACE, 0, INVALID_OFFSET).await;
        let log = opened.unwrap();
        log.wal().append(0, &[0xff]).await.unwrap();
        let error = highest_entry_of_term(log.reader(), 1).await.unwrap_err();
        assert!(
            matches!(error, ShardError::EntryInvalid { offset: 0, .. }),
            "{error}"
        );
        log.close().await.unwrap();
    })
    .await;
}

/// The quorum of term 3, of `replication_factor` members, over a log with the entries 0 to 2 of term 1, and
/// 3 and 4 of term 2, and the database of the leader.
async fn led(
    env: &Env,
    replication_factor: u32,
) -> (Quorum<SimFs, FakeReplicationProvider>, Db<SimFs>) {
    env.append_writes(0..3).await;
    for offset in 3..5 {
        let entry = LogEntry {
            term: 2,
            ..write_entry(offset, WriteRequest::default())
        };
        env.append(&entry).await;
    }
    led_as_it_is(env, replication_factor).await
}

/// The same, over the log of `env` as it is.
async fn led_as_it_is(
    env: &Env,
    replication_factor: u32,
) -> (Quorum<SimFs, FakeReplicationProvider>, Db<SimFs>) {
    let (shard, (log, mut db, commit)) = env.open_files().await;
    let term = Term {
        number: 3,
        config: TermConfig {
            features: vec![Feature::FEATURE_COMMIT_ADVERTISEMENT.into()],
            ..TermConfig::of_new_term(None)
        },
    };
    db.set_term(&term, now_millis()).await.unwrap();
    let head = log.reader().last_entry_id().await.unwrap();
    let ctx = CancellationToken::new();
    let (quorum, _writes) = Quorum::new(ctx, &shard, 3, (log, commit), head, replication_factor);
    (quorum, db)
}

/// Where the log of a member ends once it agrees with the one of the leader, by its last entry, and by what
/// it committed.
#[compio::test]
async fn a_member_agrees_with_the_log_of_the_leader() {
    let agreeing = simulate(async |env| {
        let (quorum, db) = led(&env, 1).await;
        // It commits the entries of the earlier terms
        let _written = quorum.write(Proposal::NoOp).await.unwrap();
        quorum.held(5).await.unwrap();
        let ctx = CancellationToken::new();
        let agree = async |head, commit_offset| {
            let agreed = quorum.agree(&ctx, "f1", SHARD, &head, commit_offset);
            agreed.await
        };
        for ((term, offset), commit_offset, expected) in [
            ((2, 3), None, 3),
            ((1, 1), None, 1),
            // It has entries that no later leader has
            ((1, 9), None, 2),
            ((1, 9), Some(1), 2),
            ((1, 9), Some(4), 4),
            ((1, 4), Some(4), 4),
            // It has a snapshot, and no entry
            ((INVALID_TERM, 3), None, 3),
            ((INVALID_TERM, 9), None, INVALID_OFFSET),
        ] {
            let agreed = agree(entry_id(term, offset), commit_offset).await;
            assert_eq!(
                agreed.unwrap(),
                expected,
                "{term} {offset} {commit_offset:?}"
            );
        }
        let err = agree(entry_id(9, 0), None).await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        let err = agree(entry_id(2, 4), Some(9)).await.unwrap_err();
        assert!(matches!(err, ShardError::FollowerAhead { .. }), "{err}");
        let (log, _) = quorum.close().await;
        close_files(log, db).await.unwrap();
    });
    let logs = capture_logs_at(tracing::Level::DEBUG, agreeing).await;
    let truncated = logs
        .iter()
        .filter(|line| line.contains("Truncated follower"));
    assert_eq!(truncated.count(), 3, "{logs:#?}");
}

/// The log of the leader starts at the entry 5: a member that ends before the entry 4 gets a snapshot,
/// whether it says what it committed or not.
#[compio::test]
async fn a_member_behind_the_log_of_the_leader_gets_a_snapshot() {
    let agreeing = simulate(async |env| {
        for offset in 5..7 {
            let entry = LogEntry {
                term: 2,
                ..write_entry(offset, WriteRequest::default())
            };
            env.append(&entry).await;
        }
        let (quorum, db) = led_as_it_is(&env, 1).await;
        let _written = quorum.write(Proposal::NoOp).await.unwrap();
        quorum.held(7).await.unwrap();
        let ctx = CancellationToken::new();
        for commit_offset in [Some(3), None] {
            let head = entry_id(1, 3);
            let agreed = quorum.agree(&ctx, "f1", SHARD, &head, commit_offset);
            assert_eq!(agreed.await.unwrap(), INVALID_OFFSET, "{commit_offset:?}");
        }
        let (log, _) = quorum.close().await;
        close_files(log, db).await.unwrap();
    });
    let logs = capture_logs_at(tracing::Level::INFO, agreeing).await;
    let sent = logs
        .iter()
        .filter(|line| line.contains("sending a snapshot"));
    assert_eq!(sent.count(), 2, "{logs:#?}");
}

/// The leader has a snapshot up to the entry 3, and no entry: a member that holds as much goes on from
/// there, and any other gets a snapshot.
#[compio::test]
async fn a_member_agrees_with_a_leader_without_an_entry() {
    simulate(async |env| {
        let (shard, (log, mut db, _)) = env.open_files().await;
        record_term(&mut db, 3).await;
        let head = log.reader().last_entry_id().await.unwrap();
        let (ctx, files) = (CancellationToken::new(), (log, CommitOffset::at(3)));
        let (quorum, _writes) = Quorum::new(ctx.clone(), &shard, 3, files, head, 1);
        for ((term, offset), expected) in [
            ((INVALID_TERM, 3), 3),
            ((INVALID_TERM, 2), INVALID_OFFSET),
            ((1, 2), INVALID_OFFSET),
        ] {
            let head = entry_id(term, offset);
            let agreed = quorum.agree(&ctx, "f1", SHARD, &head, None).await;
            assert_eq!(agreed.unwrap(), expected, "{term} {offset}");
        }
        let (log, _) = quorum.close().await;
        close_files(log, db).await.unwrap();
    })
    .await;
}

/// A member is attached once, and only as long as there is room for it. An observer has no vote, and can be
/// detached. One whose log is of a later term is refused, which is logged.
#[compio::test]
async fn the_members_join_and_leave() {
    let joining = simulate(async |env| {
        let (quorum, db) = led(&env, 2).await;
        let ctx = CancellationToken::new();
        let head = |name: &str, term| FollowerHead {
            name: name.to_owned(),
            head_entry_id: entry_id(term, 4),
            commit_offset: None,
        };
        let observer = Observer {
            target_shard: Some(7),
            ..Observer::default()
        };
        let db_reader = db.reader();
        assert!(quorum.has_room_for("f1").await.unwrap());
        for _ in 0..2 {
            let (follower, observing) = (head("f1", 2), head("o1", 2));
            let added = quorum.add_follower(&ctx, &follower, db_reader);
            added.await.unwrap();
            let added = quorum.add_observer(&ctx, &observer, &observing, db_reader);
            added.await.unwrap();
            assert_eq!(quorum.members(), ["f1", "o1:7"]);
        }
        assert!(quorum.has_room_for("f1").await.unwrap());
        assert!(!quorum.has_room_for("f2").await.unwrap());
        let added = quorum.add_follower(&ctx, &head("f2", 2), db_reader).await;
        let err = added.unwrap_err();
        assert!(matches!(err, ShardError::TooManyFollowers { .. }), "{err}");
        for err in [
            quorum.add_follower(&ctx, &head("f3", 9), db_reader).await,
            quorum
                .add_observer(&ctx, &observer, &head("o3", 9), db_reader)
                .await,
        ] {
            let err = err.unwrap_err();
            assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        }
        for _ in 0..2 {
            quorum.remove_observer("o1", 7).await.unwrap();
            assert_eq!(quorum.members(), ["f1"]);
        }
        let (log, _) = quorum.close().await;
        close_files(log, db).await.unwrap();
    });
    let logs = capture_logs_at(tracing::Level::INFO, joining).await;
    for failed in ["Failed to truncate follower", "Failed to truncate observer"] {
        assert!(logs.iter().any(|line| line.contains(failed)), "{logs:#?}");
    }
}

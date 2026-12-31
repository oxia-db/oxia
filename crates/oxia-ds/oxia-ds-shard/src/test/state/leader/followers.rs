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

//! The tests of the followers.

use oxia_async::CancellationToken;
use oxia_error::Status as GrpcStatus;
use oxia_proto::io::oxia::proto::v1::Status;
use oxia_proto::replication::TruncateResponse;
use oxia_rt::spawn;
use std::pin::pin;
use std::time::Duration;

use crate::transport::tests::FakeReplicationProvider;
use crate::{NewFollower, Observer, Role, ShardControl};
use oxia_ds_db::tests::{get_value, poll_now, put, puts, write_entry};

use super::fixtures::{Env, Lc, NAMESPACE, SHARD, simulate};
use super::requests::{
    add_follower, add_observer, become_leader_request, become_leader_with, follower_head, get,
    head, new_term, new_term_with_features, read_all, remove_observer, write,
};
use crate::error::ShardError;
use crate::state::leader::quorum::NO_OP_VALUE;
use crate::tests::called;
use oxia_ds_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_error::Code;
use oxia_error::ProtocolError;
use oxia_proto::replication::{EntryId, Feature};

#[compio::test]
async fn test_leader_controller_become_leader_rf2() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader_with(
            &lc,
            &become_leader_request(1, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
        )
        .await
        .unwrap();
        assert_eq!(lc.term().await, 1);
        assert_eq!(lc.settled_role().await, Role::Leader);

        let response = write(&lc, "a").await.unwrap();
        assert_eq!(response.puts.len(), 1);
        assert_eq!(response.puts[0].status, Status::OK);
        assert_eq!(response.puts[0].version.version_id, 0);
        assert_eq!(env.replication_provider.sent("f1"), vec![0]);
        let results = read_all(&lc, vec![get_value("a")]).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, Status::OK);
        assert_eq!(results[0].value.as_deref(), Some(&b"a"[..]));

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 0));
        assert_eq!(lc.term().await, 2);
        assert_eq!(lc.settled_role().await, Role::Fenced);
        let err = write(&lc, "a").await.unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        let err = read_all(&lc, vec![get_value("a")]).await.unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_add_follower() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 5).await.unwrap();
        become_leader_with(
            &lc,
            &become_leader_request(5, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
        )
        .await
        .unwrap();

        add_follower(&lc, 5, "f1", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap();
        add_follower(&lc, 5, "f2", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap();
        let err = add_follower(&lc, 5, "f3", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::AllFollowersAttached), "{err}");
        assert_eq!(err.to_string(), "all followers are already attached");
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_add_follower_repeated() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 5).await.unwrap();
        become_leader_with(
            &lc,
            &become_leader_request(5, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
        )
        .await
        .unwrap();

        add_follower(&lc, 5, "f1", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap();
        add_follower(&lc, 5, "f1", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap();
        assert_eq!(lc.quorum().await.members(), ["f1"]);
        // Even once the replication factor has no room for another
        for follower in ["f2", "f1"] {
            add_follower(&lc, 5, follower, (INVALID_TERM, INVALID_OFFSET), None)
                .await
                .unwrap();
        }
        assert_eq!(lc.quorum().await.members(), ["f1", "f2"]);
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_add_follower_truncate() {
    simulate(async |env| {
        for offset in 0..10 {
            let mut entry = write_entry(offset, puts(vec![put("my-key", "")]));
            entry.term = 5;
            env.append(&entry).await;
        }
        env.update_term(5).await;
        let lc = env.open().await;
        new_term(&lc, 6).await.unwrap();
        become_leader_with(&lc, &become_leader_request(6, 3, &[("f1", 5, 9)]))
            .await
            .unwrap();
        for _ in 10..20 {
            let response = write(&lc, "my-key").await.unwrap();
            assert_eq!(response.puts[0].status, Status::OK);
        }

        truncate_to(&env.replication_provider, 5, 9);
        add_follower(&lc, 6, "f2", (5, 12), None).await.unwrap();
        let truncates = env.replication_provider.truncates.borrow().clone();
        assert_eq!(truncates.len(), 1);
        let (follower, request) = &truncates[0];
        assert_eq!(follower, "f2");
        assert_eq!(request.namespace, NAMESPACE.as_bytes());
        assert_eq!(request.term, 6);
        assert_eq!(request.shard, SHARD);
        assert_eq!(
            (request.head_entry_id.term, request.head_entry_id.offset),
            (5, 9)
        );
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_add_follower_check_term() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 5).await.unwrap();
        become_leader_with(
            &lc,
            &become_leader_request(5, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
        )
        .await
        .unwrap();
        for term in [4, 6] {
            let err = add_follower(&lc, term, "f2", (INVALID_TERM, INVALID_OFFSET), None)
                .await
                .unwrap_err();
            assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        }
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_add_follower_rejects_unsupported_features() {
    simulate(async |env| {
        let lc = env.open().await;
        let checksum = [Feature::FEATURE_DB_CHECKSUM];
        new_term_with_features(&lc, 5, &checksum).await;
        let mut request = become_leader_request(5, 4, &[("f1", INVALID_TERM, INVALID_OFFSET)]);
        request.features_supported = vec![Feature::FEATURE_DB_CHECKSUM.into()];
        become_leader_with(&lc, &request).await.unwrap();

        let invalid = (INVALID_TERM, INVALID_OFFSET);
        let err = add_follower_with_features(&lc, "f2", invalid, Some(&[]))
            .await
            .unwrap_err();
        assert!(
            matches!(err, ShardError::FollowerFeaturesMissing { .. }),
            "{err}"
        );
        assert_eq!(
            ProtocolError::from_status(&GrpcStatus::from(err)),
            Some(ProtocolError::UnsupportedFeatures)
        );
        add_follower_with_features(&lc, "f2", invalid, None)
            .await
            .unwrap();
        add_follower_with_features(&lc, "f3", invalid, Some(&checksum))
            .await
            .unwrap();
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_become_leader_with_follower_seeded_from_snapshot() {
    // The first entry of the leader's log, whose last one is 9, or -1 for none,
    // the last entry of its database, which is behind the log after a crash,
    // the follower's offset, and the first entry it gets, or -1 for a snapshot
    for (wal_first_offset, db_offset, follower_offset, first_append) in [
        (0, 9, 5, 6),
        (6, 9, 5, 6),
        (8, 9, 5, INVALID_OFFSET),
        (INVALID_OFFSET, 9, 9, 10),
        (INVALID_OFFSET, 9, 5, INVALID_OFFSET),
        (2, 3, 5, 6),
        (2, 3, 9, 10),
    ] {
        simulate(async |env| {
            env.seed(wal_first_offset, 10, db_offset, 1).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            // A leader whose database is behind its log waits for the entry of its
            // term, which a follower that needs a snapshot doesn't get
            let request = become_leader_request(2, 3, &[("f1", INVALID_TERM, follower_offset)]);
            let led = become_leader_with(&lc, &request);
            oxia_rt::timeout(Duration::from_secs(10), led)
                .await
                .expect("the follower gets the entry of the term")
                .unwrap();
            let _ = oxia_rt::timeout(Duration::from_millis(100), write(&lc, "other-key")).await;

            assert!(
                env.replication_provider.truncates.borrow().is_empty(),
                "the empty wal of the follower got truncated"
            );
            env.check_first_append("f1", first_append).await;
            lc.close().await;
        })
        .await;
    }
}

#[compio::test]
async fn test_leader_controller_become_leader_with_empty_wal_and_follower_with_entries() {
    for follower_offset in [9, 5, 12] {
        simulate(async |env| {
            env.seed(INVALID_OFFSET, 0, 9, 0).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            let result = become_leader_with(
                &lc,
                &become_leader_request(2, 3, &[("f1", 0, follower_offset)]),
            )
            .await;
            if follower_offset == 12 {
                let err = result.unwrap_err();
                assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
            } else {
                result.unwrap();
                assert!(
                    env.replication_provider.truncates.borrow().is_empty(),
                    "the follower got truncated"
                );
                env.check_first_append("f1", INVALID_OFFSET).await;
            }
            lc.close().await;
        })
        .await;
    }
}

#[compio::test]
async fn test_leader_controller_become_leader_with_follower_behind_the_wal_of_the_leader() {
    struct Case {
        wal_first_offset: i64,
        wal_term_two_offset: i64,
        follower_offset: i64,
        follower_commit_offset: Option<i64>,
        late: bool,
        truncate_offset: Option<i64>,
        first_append: i64,
    }
    let case = |wal_first_offset,
                follower_offset,
                follower_commit_offset,
                late,
                truncate_offset,
                first_append| Case {
        wal_first_offset,
        wal_term_two_offset: 0,
        follower_offset,
        follower_commit_offset,
        late,
        truncate_offset,
        first_append,
    };
    let cases = [
        case(6, 5, Some(5), false, None, 6),
        case(6, 5, Some(5), true, None, 6),
        case(6, 5, Some(7), false, None, 6),
        case(6, 7, Some(5), false, Some(5), 6),
        case(6, 7, Some(5), true, Some(5), 6),
        Case {
            wal_term_two_offset: 6,
            ..case(0, 7, Some(3), false, Some(5), 6)
        },
        case(8, 5, Some(5), false, None, INVALID_OFFSET),
        case(0, 5, None, false, Some(INVALID_OFFSET), 0),
        case(6, 5, None, false, None, INVALID_OFFSET),
    ];
    for test in cases {
        simulate(async |env| {
            let lc = env
                .leader_with_wal_after(test.wal_first_offset, test.wal_term_two_offset)
                .await;
            truncate_to(
                &env.replication_provider,
                3,
                test.truncate_offset.unwrap_or(INVALID_OFFSET),
            );
            let mut request = become_leader_request(3, 3, &[]);
            if !test.late {
                request = become_leader_request(3, 3, &[("f1", 1, test.follower_offset)]);
                request.followers[0].commit_offset = test.follower_commit_offset;
            }
            become_leader_with(&lc, &request).await.unwrap();
            if test.late {
                add_follower(
                    &lc,
                    3,
                    "f1",
                    (1, test.follower_offset),
                    test.follower_commit_offset,
                )
                .await
                .unwrap();
            }

            let truncates = env.replication_provider.truncates.borrow().clone();
            match test.truncate_offset {
                Some(offset) => {
                    assert_eq!(truncates.len(), 1);
                    assert_eq!(truncates[0].1.head_entry_id.offset, offset);
                }
                None => assert!(truncates.is_empty(), "the follower got truncated"),
            }
            env.check_first_append("f1", test.first_append).await;
            lc.close().await;
        })
        .await;
    }
}

#[compio::test]
async fn test_leader_controller_refuses_a_follower_with_committed_entries_it_doesnt_have() {
    for late in [false, true] {
        simulate(async |env| {
            let lc = env.leader_with_wal_after(0, 0).await;
            let err = if late {
                become_leader_with(&lc, &become_leader_request(3, 3, &[]))
                    .await
                    .unwrap();
                add_follower(&lc, 3, "f1", (2, 12), Some(12))
                    .await
                    .unwrap_err()
            } else {
                let mut request = become_leader_request(3, 3, &[("f1", 2, 12)]);
                request.followers[0].commit_offset = Some(12);
                let err = become_leader_with(&lc, &request).await.unwrap_err();
                assert_eq!(lc.settled_role().await, Role::Fenced);
                err
            };
            assert!(matches!(err, ShardError::FollowerAhead { .. }), "{err}");
            assert_eq!(
                err.to_string(),
                "the follower has committed entries the leader doesn't have. follower-commit-offset: 12 - \
                 leader-head-offset: 9: oxia: resource conflict"
            );
            assert_eq!(
                ProtocolError::from_status(&GrpcStatus::from(err)),
                Some(ProtocolError::ResourceConflict)
            );
            assert!(
                env.replication_provider.truncates.borrow().is_empty(),
                "the follower got truncated"
            );
            lc.close().await;
        })
        .await;
    }
}

#[compio::test]
async fn test_leader_controller_become_leader_rejects_a_follower_of_a_higher_term() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let err = become_leader_with(&lc, &become_leader_request(1, 2, &[("f1", 0, 0)]))
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_become_leader_commits_earlier_terms_with_an_entry_of_its_term_with_followers()
 {
    simulate(async |env| {
        env.append_writes(0..1).await;
        env.replication_provider.manual_acks.set(true);
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();

        let mut leading = spawn({
            let lc = lc.clone();
            async move {
                become_leader_with(
                    &lc,
                    &become_leader_request(2, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
                )
                .await
            }
        });
        env.eventually(async || !env.replication_provider.entries("f1").is_empty())
            .await;
        assert_eq!(env.replication_provider.entries("f1")[0].term, 1);
        env.replication_provider.ack("f1", 0);

        env.eventually(async || env.replication_provider.entries("f1").len() == 2)
            .await;
        let entry = env.replication_provider.entries("f1")[1].clone();
        assert_eq!((entry.term, entry.offset), (2, 1));
        assert_eq!(entry.value, NO_OP_VALUE);
        assert!(
            oxia_rt::timeout(Duration::from_millis(100), &mut leading)
                .await
                .is_err(),
            "BecomeLeader returned before the entry of its term is committed"
        );

        env.replication_provider.ack("f1", 1);
        leading.await.unwrap().unwrap();
        assert_eq!(lc.settled_role().await, Role::Leader);
        assert_eq!(
            get(&lc.db().await.unwrap(), "key-0").await.status,
            Status::OK
        );
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_become_leader_rejects_more_followers_than_the_replication_factor() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let invalid = (INVALID_TERM, INVALID_OFFSET);
        let request = become_leader_request(
            1,
            2,
            &[("f1", invalid.0, invalid.1), ("f2", invalid.0, invalid.1)],
        );
        let err = become_leader_with(&lc, &request).await.unwrap_err();
        assert!(matches!(err, ShardError::TooManyFollowers { .. }), "{err}");
        assert_eq!(lc.settled_role().await, Role::Fenced);
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_add_follower_rejects_when_not_leader() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let err = add_follower(&lc, 1, "f1", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_add_follower_of_an_earlier_term_without_truncation() {
    simulate(async |env| {
        let lc = env.leader_with_term_history().await;
        add_follower(&lc, 3, "f1", (1, 1), None).await.unwrap();
        env.check_first_append("f1", 2).await;
        assert!(env.replication_provider.truncates.borrow().is_empty());
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_add_follower_fails_when_the_truncation_fails() {
    for observer in [false, true] {
        simulate(async |env| {
            let lc = env.leader_with_term_history().await;
            *env.replication_provider.truncate.borrow_mut() =
                Box::new(|_, _| Err(GrpcStatus::new(Code::Unknown, "injected")));
            let err = if observer {
                add_observer(&lc, 3, "f1", (0, 0), None).await
            } else {
                add_follower(&lc, 3, "f1", (0, 0), None).await
            }
            .unwrap_err();
            assert!(
                matches!(&err, ShardError::FollowerCallFailed(status) if status.message() == "injected"),
                "{err}"
            );
            assert_eq!(GrpcStatus::from(err).message(), "injected");
            let truncates = env.replication_provider.truncates.borrow().clone();
            assert_eq!(
                (
                    truncates[0].1.head_entry_id.term,
                    truncates[0].1.head_entry_id.offset
                ),
                (INVALID_TERM, INVALID_OFFSET)
            );
            lc.close().await;
        })
        .await;
    }
}

/// The leader has the entries 0 and 1 of term 1, and 2 of term 2. The follower has others at 0 and 1, from
/// before, and led term 2 itself. The leader asks it again, or the member of a split child, which observes it for
/// another shard, as it doesn't have the entry that is left at first.
#[compio::test]
async fn test_leader_controller_add_follower_truncates_until_it_has_the_last_entry_of_the_follower()
{
    for (target_shard, first_append) in [(None, 0), (Some(10), INVALID_OFFSET)] {
        simulate(async |env| {
            let lc = env.leader_with_term_history().await;
            let mut left = vec![(INVALID_TERM, INVALID_OFFSET), (0, 1)];
            *env.replication_provider.truncate.borrow_mut() = Box::new(move |_, _| {
                let (term, offset) = left.pop().expect("a third truncation");
                Ok(truncated_to(term, offset))
            });
            if target_shard.is_some() {
                add_observer(&lc, 3, "f1", (2, 5), target_shard).await
            } else {
                add_follower(&lc, 3, "f1", (2, 5), None).await
            }
            .unwrap();
            let truncates = env.replication_provider.truncates.borrow().clone();
            let asked = truncates.iter().map(|(follower, request)| {
                let head = &request.head_entry_id;
                assert_eq!((follower.as_str(), request.term), ("f1", 3));
                assert_eq!(request.shard, target_shard.unwrap_or(SHARD));
                (head.term, head.offset)
            });
            let asked: Vec<_> = asked.collect();
            assert_eq!(asked, [(2, 2), (INVALID_TERM, INVALID_OFFSET)]);
            env.check_first_append("f1", first_append).await;
            lc.close().await;
        })
        .await;
    }
}

/// A new leader opens the streams of its followers in the same order on each
/// run, as `BecomeLeader` encodes them in the order of their names: in the
/// order of a hash map, which differs between two runs of a process, a seed of
/// the simulation wouldn't replay.
#[compio::test]
async fn test_leader_controller_become_leader_opens_the_streams_in_the_same_order() {
    let first = simulate(streams_opened).await;
    assert_eq!(first.len(), FOLLOWERS.len());
    assert_eq!(simulate(streams_opened).await, first);
}

/// The close of a leader ends the streams of its followers in the same order
/// on each run, as it closes them in the order of their names: in the order of
/// a hash map, which differs between two runs of a process, a seed of the
/// simulation wouldn't replay.
#[compio::test]
async fn test_leader_controller_close_ends_the_streams_in_the_same_order() {
    let first = simulate(streams_ended).await;
    assert_eq!(first.len(), FOLLOWERS.len());
    assert_eq!(simulate(streams_ended).await, first);
}

async fn add_follower_with_features(
    lc: &Lc,
    follower: &str,
    (head_term, head_offset): (i64, i64),
    features: Option<&[Feature]>,
) -> Result<(), ShardError> {
    lc.add_follower(
        &CancellationToken::new(),
        NewFollower {
            term: lc.term().await,
            head: follower_head(follower, (head_term, head_offset), None),
            features_supported: features
                .map(|features| features.iter().map(|f| (*f).into()).collect()),
            ..NewFollower::default()
        },
    )
    .await
}

/// Makes the followers answer a truncation with the head `(term, offset)`.
fn truncate_to(replication_provider: &FakeReplicationProvider, term: i64, offset: i64) {
    *replication_provider.truncate.borrow_mut() =
        Box::new(move |_, _| Ok(truncated_to(term, offset)));
}

/// The answer of a follower whose last entry is that of `term` and `offset`.
fn truncated_to(term: i64, offset: i64) -> TruncateResponse {
    let head = EntryId {
        term,
        offset,
        ..EntryId::default()
    };
    TruncateResponse {
        head_entry_id: head.into(),
        ..TruncateResponse::default()
    }
}

/// The followers of [`leader_with_followers`], in no order.
const FOLLOWERS: [&str; 8] = ["f5", "f2", "f8", "f1", "f7", "f3", "f6", "f4"];

/// A leader of term 5 whose `BecomeLeader` names the [`FOLLOWERS`].
async fn leader_with_followers(env: &Env) -> Lc {
    let lc = env.open().await;
    new_term(&lc, 5).await.unwrap();
    let heads: Vec<_> = FOLLOWERS
        .iter()
        .map(|follower| (*follower, INVALID_TERM, INVALID_OFFSET))
        .collect();
    let replication_factor = u32::try_from(FOLLOWERS.len()).unwrap() + 1;
    become_leader_with(&lc, &become_leader_request(5, replication_factor, &heads))
        .await
        .unwrap();
    lc
}

/// The followers whose streams a new leader opens, in the order it opens them.
async fn streams_opened(env: Env) -> Vec<String> {
    let lc = leader_with_followers(&env).await;
    env.eventually(async || env.replication_provider.open.get() == 8)
        .await;
    lc.close().await;
    let streams = env.replication_provider.streams.borrow();
    streams
        .iter()
        .map(|opened| opened.follower.clone())
        .collect()
}

/// The followers whose streams the close of a leader ends, in the order they
/// end.
async fn streams_ended(env: Env) -> Vec<String> {
    let lc = leader_with_followers(&env).await;
    env.eventually(async || env.replication_provider.open.get() == 8)
        .await;
    env.replication_provider.ended.borrow_mut().clear();
    lc.close().await;
    env.replication_provider.ended.take()
}

/// A follower that joins does so though its caller goes away: it truncates its log all the same, and would refuse
/// to do it again in the term. The same call again waits for the first, and finds it attached.
#[compio::test]
async fn a_follower_joins_without_its_caller() {
    simulate(async |env| {
        let lc = leader_without_f2(&env).await;
        let adding = called(&lc, async |lc| {
            add_follower(lc, 2, "f2", (0, 5), None).await
        });
        let added = oxia_rt::timeout(Duration::from_millis(20), adding).await;
        added.expect_err("the follower answered");
        let mut again = pin!(add_follower(&lc, 2, "f2", (0, 5), None));
        let added = oxia_rt::timeout(Duration::from_millis(20), again.as_mut()).await;
        added.expect_err("it doesn't wait for the first");

        env.replication_provider.answer_truncates();
        again.await.unwrap();
        assert_eq!(env.replication_provider.truncates.borrow().len(), 1);
        assert_eq!(lc.quorum().await.members(), ["f1", "f2"]);
        lc.close().await;
    })
    .await;
}

/// A call that waits for its turn leaves the queue as its caller goes away: only the one that waits for its member
/// goes on. So a member that is gone doesn't hold up the others again and again.
#[compio::test]
async fn a_call_whose_caller_is_gone_does_not_wait_for_its_turn() {
    simulate(async |env| {
        let lc = leader_without_f2(&env).await;
        for _ in 0..3 {
            let ctx = CancellationToken::new();
            let _ends_with_the_call = ctx.clone().drop_guard();
            let new_follower = NewFollower {
                term: 2,
                head: follower_head("f2", (0, 5), None),
                observer: Some(Observer {
                    target_shard: Some(7),
                    ..Observer::default()
                }),
                ..NewFollower::default()
            };
            let adding = called(&lc, async move |lc| {
                lc.add_follower(&ctx, new_follower).await
            });
            let added = oxia_rt::timeout(Duration::from_millis(20), adding).await;
            added.expect_err("the observer answered");
        }
        let mut next = pin!(add_observer(&lc, 2, "f3", (0, 5), Some(7)));
        assert!(poll_now(next.as_mut()).is_pending());

        // The next one has its turn after the first alone, which doesn't join
        *env.replication_provider.truncate.borrow_mut() = Box::new(|follower, _| match follower {
            "f2" => Err(GrpcStatus::unavailable("it is gone")),
            _ => Ok(truncated_to(INVALID_TERM, INVALID_OFFSET)),
        });
        env.replication_provider.answer_truncates();
        next.await.unwrap();
        let truncates = env.replication_provider.truncates.borrow().clone();
        let asked: Vec<_> = truncates.iter().map(|(name, _)| &**name).collect();
        assert_eq!(asked, ["f2", "f3"]);
        lc.close().await;
    })
    .await;
}

/// An observer that is removed while it joins doesn't stay: the removal waits for that. Both end at once with
/// the term.
#[compio::test]
async fn a_removal_waits_for_the_observer_that_joins() {
    for ends in [false, true] {
        simulate(async |env| {
            let lc = leader_without_f2(&env).await;
            let mut adding = pin!(add_observer(&lc, 2, "f2", (0, 5), Some(7)));
            let mut removing = pin!(remove_observer(&lc, 2, "f2", 7));
            let both = async { tokio::join!(biased; adding.as_mut(), removing.as_mut()) };
            let both = oxia_rt::timeout(Duration::from_millis(20), both).await;
            both.expect_err("the observer answered");
            assert!(poll_now(removing.as_mut()).is_pending());
            if ends {
                let fenced = oxia_rt::timeout(Duration::from_secs(10), new_term(&lc, 3)).await;
                fenced.expect("it waits for the observer").unwrap();
                let err = adding.await.unwrap_err();
                assert!(matches!(err, ShardError::Cancelled), "{err}");
                let err = removing.await.unwrap_err();
                assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
            } else {
                env.replication_provider.answer_truncates();
                adding.await.unwrap();
                removing.await.unwrap();
                assert_eq!(lc.quorum().await.members(), ["f1"]);
            }
            lc.close().await;
        })
        .await;
    }
}

/// The leader of term 2, with `f1`, whose other members leave a truncation without an answer.
async fn leader_without_f2(env: &Env) -> Lc {
    let lc = env.leader(1).await;
    write(&lc, "a").await.unwrap();
    new_term(&lc, 2).await.unwrap();
    let leadership = become_leader_request(2, 3, &[("f1", 1, 0)]);
    become_leader_with(&lc, &leadership).await.unwrap();
    env.replication_provider.block_truncate.set(true);
    lc
}

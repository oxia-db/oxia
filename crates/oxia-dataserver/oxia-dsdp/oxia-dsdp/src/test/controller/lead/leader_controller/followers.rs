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

use oxia_error::Status as GrpcStatus;
use oxia_proto::io::oxia::proto::v1::Status;
use oxia_proto::replication::TruncateResponse;
use std::time::Duration;

use crate::controller::statemachine::tests::write_entry;
use crate::controller::term::{NewFollower, Role};
use crate::rpc::rpc_provider::tests::FakeReplicationRpc;
use oxia_db::tests::{get_value, put, puts};

use super::fixtures::{Env, Lc, NAMESPACE, SHARD, simulate};
use super::requests::{
    add_follower, add_observer, become_leader_request, become_leader_with, follower_head, get,
    head, new_term, new_term_with_features, read_all, write,
};
use crate::controller::lead::leader_controller::error::LeaderError;
use crate::controller::lead::leader_controller::leader_controller::NO_OP_VALUE;
use crate::controller::lead::quorum_ack_tracker::QuorumAckError;
use oxia_db::INVALID_TERM;
use oxia_error::Code;
use oxia_error::ProtocolError;
use oxia_proto::replication::{EntryId, Feature};
use oxia_wal::INVALID_OFFSET;
use std::rc::Rc;

#[test]
fn test_leader_controller_become_leader_rf2() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader_with(
            &lc,
            &become_leader_request(1, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
        )
        .await
        .unwrap();
        assert_eq!(lc.term(), 1);
        assert_eq!(lc.role(), Role::Leader);

        let response = write(&lc, "a").await.unwrap();
        assert_eq!(response.puts.len(), 1);
        assert_eq!(response.puts[0].status, Status::OK);
        assert_eq!(response.puts[0].version.version_id, 0);
        assert_eq!(env.rpc.sent("f1"), vec![0]);
        let results = read_all(&lc, vec![get_value("a")]).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, Status::OK);
        assert_eq!(results[0].value.as_deref(), Some(&b"a"[..]));

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 0));
        assert_eq!(lc.term(), 2);
        assert_eq!(lc.role(), Role::Fenced);
        assert!(lc.state.borrow().followers.is_empty());
        let err = write(&lc, "a").await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        let err = read_all(&lc, vec![get_value("a")]).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower() {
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
        assert!(matches!(err, LeaderError::AllFollowersAttached), "{err}");
        assert_eq!(err.to_string(), "all followers are already attached");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_repeated() {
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
        assert_eq!(lc.state.borrow().followers.len(), 1);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_truncate() {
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

        truncate_to(&env.rpc, 5, 9);
        add_follower(&lc, 6, "f2", (5, 12), None).await.unwrap();
        let truncates = env.rpc.truncates.borrow().clone();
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
        lc.close().await.unwrap();
    });
}

/// A follower that led a term whose entries never reached a quorum, and missed
/// the election of the leader, gets its uncommitted entries truncated.
#[test]
fn test_leader_controller_add_follower_truncates_a_deposed_leader() {
    simulate(async |env| {
        for offset in 0..10 {
            let mut entry = write_entry(offset, puts(vec![put("my-key", "")]));
            entry.term = 5;
            env.append(&entry).await;
        }
        env.update_term(5).await;
        let lc = env.open().await;
        new_term(&lc, 7).await.unwrap();
        become_leader_with(&lc, &become_leader_request(7, 3, &[("f1", 5, 9)]))
            .await
            .unwrap();

        let err = add_follower(&lc, 7, "f2", (8, 10), None).await.unwrap_err();
        assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");

        let err = add_follower(&lc, 7, "f2", (6, 10), None).await.unwrap_err();
        assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");

        truncate_to(&env.rpc, 5, 9);
        add_follower(&lc, 7, "f2", (6, 10), Some(9)).await.unwrap();
        let truncates = env.rpc.truncates.borrow().clone();
        assert_eq!(truncates.len(), 1);
        let (follower, request) = &truncates[0];
        assert_eq!(follower, "f2");
        assert_eq!(request.term, 7);
        assert_eq!(
            (request.head_entry_id.term, request.head_entry_id.offset),
            (INVALID_TERM, 9)
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_truncates_an_entry_of_another_term_to_the_commit_offset() {
    for (follower_offset, follower_commit_offset) in [(9, 8), (8, 7)] {
        simulate(async |env| {
            let lc = env.leader_with_wal_after(0, 10).await;
            truncate_to(&env.rpc, 1, follower_commit_offset);
            become_leader_with(&lc, &become_leader_request(3, 3, &[]))
                .await
                .unwrap();
            add_follower(
                &lc,
                3,
                "f1",
                (2, follower_offset),
                Some(follower_commit_offset),
            )
            .await
            .unwrap();

            let truncates = env.rpc.truncates.borrow().clone();
            assert_eq!(truncates.len(), 1);
            let head = &truncates[0].1.head_entry_id;
            assert_eq!(
                (head.term, head.offset),
                (INVALID_TERM, follower_commit_offset)
            );
            env.check_first_append("f1", follower_commit_offset + 1)
                .await;
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_leader_controller_add_follower_check_term() {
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
            assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");
        }
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_rejects_unsupported_features() {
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
            matches!(err, LeaderError::FollowerMissingFeatures { .. }),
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
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_with_follower_seeded_from_snapshot() {
    // The first entry of the leader's log, or -1 for none, the follower's
    // offset, and the first entry it gets, or -1 for a snapshot
    for (wal_first_offset, follower_offset, first_append) in [
        (0, 5, 6),
        (6, 5, 6),
        (8, 5, INVALID_OFFSET),
        (INVALID_OFFSET, 9, 10),
        (INVALID_OFFSET, 5, INVALID_OFFSET),
    ] {
        simulate(async |env| {
            env.seed(wal_first_offset, 10, 1).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            become_leader_with(
                &lc,
                &become_leader_request(2, 3, &[("f1", INVALID_TERM, follower_offset)]),
            )
            .await
            .unwrap();
            let _ = env
                .runtime
                .timeout(Duration::from_millis(100), write(&lc, "other-key"))
                .await;

            assert!(
                env.rpc.truncates.borrow().is_empty(),
                "the empty wal of the follower got truncated"
            );
            env.check_first_append("f1", first_append).await;
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_leader_controller_become_leader_with_empty_wal_and_follower_with_entries() {
    for follower_offset in [9, 5, 12] {
        simulate(async |env| {
            env.seed(INVALID_OFFSET, 0, 0).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            let result = become_leader_with(
                &lc,
                &become_leader_request(2, 3, &[("f1", 0, follower_offset)]),
            )
            .await;
            if follower_offset == 12 {
                let err = result.unwrap_err();
                assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");
            } else {
                result.unwrap();
                assert!(
                    env.rpc.truncates.borrow().is_empty(),
                    "the follower got truncated"
                );
                env.check_first_append("f1", INVALID_OFFSET).await;
            }
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_leader_controller_become_leader_with_follower_behind_the_wal_of_the_leader() {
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
            truncate_to(&env.rpc, 3, test.truncate_offset.unwrap_or(INVALID_OFFSET));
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

            let truncates = env.rpc.truncates.borrow().clone();
            match test.truncate_offset {
                Some(offset) => {
                    assert_eq!(truncates.len(), 1);
                    assert_eq!(truncates[0].1.head_entry_id.offset, offset);
                }
                None => assert!(truncates.is_empty(), "the follower got truncated"),
            }
            env.check_first_append("f1", test.first_append).await;
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_leader_controller_refuses_a_follower_with_committed_entries_it_doesnt_have() {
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
                assert_eq!(lc.role(), Role::Fenced);
                err
            };
            assert!(matches!(err, LeaderError::FollowerAhead { .. }), "{err}");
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
                env.rpc.truncates.borrow().is_empty(),
                "the follower got truncated"
            );
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_leader_controller_become_leader_rejects_a_follower_of_a_higher_term() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let err = become_leader_with(&lc, &become_leader_request(1, 2, &[("f1", 0, 0)]))
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_commits_earlier_terms_with_an_entry_of_its_term_with_followers()
 {
    simulate(async |env| {
        env.append_writes(0..1).await;
        env.rpc.manual_acks.set(true);
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();

        let mut leading = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move {
                become_leader_with(
                    &lc,
                    &become_leader_request(2, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
                )
                .await
            }
        });
        env.eventually(|| !env.rpc.entries("f1").is_empty()).await;
        assert_eq!(env.rpc.entries("f1")[0].term, 1);
        env.rpc.ack("f1", 0);

        env.eventually(|| env.rpc.entries("f1").len() == 2).await;
        let entry = env.rpc.entries("f1")[1].clone();
        assert_eq!((entry.term, entry.offset), (2, 1));
        assert_eq!(entry.value, NO_OP_VALUE);
        assert!(
            env.runtime
                .timeout(Duration::from_millis(100), &mut leading)
                .await
                .is_err(),
            "BecomeLeader returned before the entry of its term is committed"
        );

        env.rpc.ack("f1", 1);
        leading.await.unwrap();
        assert_eq!(lc.role(), Role::Leader);
        assert_eq!(get(&lc.db().unwrap(), "key-0").await.status, Status::OK);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_rejects_more_followers_than_the_replication_factor() {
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
        assert!(
            matches!(
                err,
                LeaderError::Tracker(QuorumAckError::TooManyCursors { .. })
            ),
            "{err}"
        );
        assert_eq!(lc.role(), Role::Fenced);
        assert!(lc.state.borrow().followers.is_empty());
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_rejects_when_not_leader() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let err = add_follower(&lc, 1, "f1", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_of_an_earlier_term_without_truncation() {
    simulate(async |env| {
        let lc = env.leader_with_term_history().await;
        add_follower(&lc, 3, "f1", (1, 1), None).await.unwrap();
        env.check_first_append("f1", 2).await;
        assert!(env.rpc.truncates.borrow().is_empty());
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_fails_when_the_truncation_fails() {
    for observer in [false, true] {
        simulate(async |env| {
            let lc = env.leader_with_term_history().await;
            *env.rpc.truncate.borrow_mut() =
                Box::new(|_, _| Err(GrpcStatus::new(Code::Unknown, "injected")));
            let err = if observer {
                add_observer(&lc, 3, "f1", (0, 0), None).await
            } else {
                add_follower(&lc, 3, "f1", (0, 0), None).await
            }
            .unwrap_err();
            assert!(
                matches!(&err, LeaderError::Rpc(status) if status.message() == "injected"),
                "{err}"
            );
            assert_eq!(GrpcStatus::from(err).message(), "injected");
            let truncates = env.rpc.truncates.borrow().clone();
            assert_eq!(
                (
                    truncates[0].1.head_entry_id.term,
                    truncates[0].1.head_entry_id.offset
                ),
                (INVALID_TERM, INVALID_OFFSET)
            );
            lc.close().await.unwrap();
        });
    }
}

/// A new leader opens the streams of its followers in the same order on each
/// run, as `BecomeLeader` encodes them in the order of their names: in the
/// order of a hash map, which differs between two runs of a process, a seed of
/// the simulation wouldn't replay.
#[test]
fn test_leader_controller_become_leader_opens_the_streams_in_the_same_order() {
    let first = simulate(streams_opened);
    assert_eq!(first.len(), FOLLOWERS.len());
    assert_eq!(simulate(streams_opened), first);
}

/// The close of a leader ends the streams of its followers in the same order
/// on each run, as it closes them in the order of their names: in the order of
/// a hash map, which differs between two runs of a process, a seed of the
/// simulation wouldn't replay.
#[test]
fn test_leader_controller_close_ends_the_streams_in_the_same_order() {
    let first = simulate(streams_ended);
    assert_eq!(first.len(), FOLLOWERS.len());
    assert_eq!(simulate(streams_ended), first);
}

async fn add_follower_with_features(
    lc: &Lc,
    follower: &str,
    (head_term, head_offset): (i64, i64),
    features: Option<&[Feature]>,
) -> Result<(), LeaderError> {
    lc.add_follower(&NewFollower {
        term: lc.term(),
        head: follower_head(follower, (head_term, head_offset), None),
        features_supported: features.map(|features| features.iter().map(|f| (*f).into()).collect()),
        ..NewFollower::default()
    })
    .await
}

/// Makes the followers answer a truncation with the head `(term, offset)`.
fn truncate_to(rpc: &FakeReplicationRpc, term: i64, offset: i64) {
    *rpc.truncate.borrow_mut() = Box::new(move |_, _| {
        let head = EntryId {
            term,
            offset,
            ..EntryId::default()
        };
        Ok(TruncateResponse {
            head_entry_id: head.into(),
            ..TruncateResponse::default()
        })
    });
}

/// The followers of [`leader_with_followers`], in no order.
const FOLLOWERS: [&str; 8] = ["f5", "f2", "f8", "f1", "f7", "f3", "f6", "f4"];

/// A leader of term 5 whose `BecomeLeader` names the [`FOLLOWERS`].
async fn leader_with_followers(env: &Env) -> Rc<Lc> {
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
    env.eventually(|| env.rpc.open.get() == 8).await;
    lc.close().await.unwrap();
    let streams = env.rpc.streams.borrow();
    streams
        .iter()
        .map(|opened| opened.follower.clone())
        .collect()
}

/// The followers whose streams the close of a leader ends, in the order they
/// end.
async fn streams_ended(env: Env) -> Vec<String> {
    let lc = leader_with_followers(&env).await;
    env.eventually(|| env.rpc.open.get() == 8).await;
    env.rpc.ended.borrow_mut().clear();
    lc.close().await.unwrap();
    env.rpc.ended.take()
}

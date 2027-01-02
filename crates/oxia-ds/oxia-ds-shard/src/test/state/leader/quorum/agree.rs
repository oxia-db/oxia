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

use std::rc::Rc;

use futures_util::future::join;
use oxia_ds_db::Db;
use oxia_proto::replication::TruncateResponse;
use roble::sim::SimFs;

use super::*;
use crate::log::tests::{
    NAMESPACE, SEGMENT_SIZE, append_all, entry, entry_id, log_config_with, open_log, run,
};
use crate::state::leader::tests::{Env, SHARD, simulate};
use crate::tests::files::close_files;
use crate::transport::tests::FakeReplicationProvider;

/// The highest entry of a term is found by a binary search on the terms,
/// which never go down.
#[compio::test]
async fn test_highest_entry_of_term() {
    run("terms", async |dir| {
        let config = log_config_with(&dir, SEGMENT_SIZE);
        let opened = open_log(&config, NAMESPACE, 0, INVALID_OFFSET).await;
        let log = opened.unwrap();
        let of_none = highest_entry_of_term(&log, 1).await.unwrap();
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
            let highest = highest_entry_of_term(&log, term).await.unwrap();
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
        let error = highest_entry_of_term(&log, 1).await.unwrap_err();
        assert!(
            matches!(error, ShardError::EntryInvalid { offset: 0, .. }),
            "{error}"
        );
        log.close().await.unwrap();
    })
    .await;
}

/// The term of the leader.
const TERM: i64 = 9;

const NONE: (i64, i64) = (INVALID_TERM, INVALID_OFFSET);

/// The leader has the member drop its entries until the last one is an entry of its own: it then has those
/// before it too. It never names one past the end of the log of the member, which would refuse it.
#[compio::test]
async fn test_leader_asks_until_it_has_the_last_entry_of_the_member() {
    let cases: [(&[i64], &[i64], &[_], _); 6] = [
        // It has it
        (&[1, 1, 2, 4], &[1, 1, 2], &[], 2),
        (&[1, 1, 2, 4], &[1, 1, 2, 2, 2], &[(2, 2)], 2),
        // The member led term 3 in vain
        (&[1, 1, 1, 1, 2, 4], &[1, 1, 1, 1, 3], &[(2, 4)], 3),
        // It led two terms in vain, and the leader the one between them
        (&[1, 1, 2, 2, 4, 6], &[1, 1, 2, 3, 5], &[(4, 4), (2, 3)], 2),
        // The leader has more entries of term 2 than the member has at all
        (&[1, 1, 2, 2, 2, 4], &[1, 1, 3], &[(2, 2)], 1),
        // They share nothing
        (&[2, 2, 4], &[1, 3], &[(2, 1), NONE], INVALID_OFFSET),
    ];
    for (leader, member, asked, agreed) in cases {
        for commit_offset in [None, Some(INVALID_OFFSET)] {
            simulate(async |env| {
                truncate_log_of(&env, member);
                let quorum = Leading::new(&env, 0, leader).await;
                let result = quorum.agree(member, commit_offset).await.unwrap();
                let context = format!("{leader:?} and {member:?}, {commit_offset:?}");
                assert_eq!(
                    (result, requests(&env)),
                    (agreed, asked.to_vec()),
                    "{context}"
                );
                quorum.close().await;
            })
            .await;
        }
    }
}

/// The server of a member that predates the comparison of terms goes by the offset alone, as Go's, and answers
/// with the term of the leader. The leader takes its answer, as it did before. But one whose log ends before the
/// entry that the leader would name keeps its last entry, which the leader doesn't have: it failed before, and
/// still doesn't join.
#[compio::test]
async fn test_leader_takes_the_answer_of_a_member_that_goes_by_the_offset() {
    let cases: [(&[i64], &[i64], &[_], _); 3] = [
        (&[1, 1, 2, 4], &[1, 1, 2, 2, 2], &[(2, 2)], Some(2)),
        // It keeps its entry of term 3
        (&[1, 1, 1, 1, 2, 4], &[1, 1, 1, 1, 3], &[(2, 4)], Some(4)),
        (&[1, 1, 2, 2, 4], &[1, 1, 3], &[(2, 2)], None),
    ];
    for (leader, member, asked, agreed) in cases {
        simulate(async |env| {
            answer_truncates(&env, |request| {
                entry_id(request.term, request.head_entry_id.offset)
            });
            let quorum = Leading::new(&env, 0, leader).await;
            let result = quorum.agree(member, None).await;
            assert_eq!(requests(&env), asked, "{leader:?} and {member:?}");
            match (agreed, result) {
                (Some(offset), Ok(agreed)) => {
                    assert_eq!(agreed, offset, "{leader:?} and {member:?}")
                }
                (None, Err(err)) => {
                    assert!(
                        matches!(err, ShardError::FollowerDiverged { head_offset: 2 }),
                        "{err}"
                    );
                }
                (_, result) => panic!("{leader:?} and {member:?}: {result:?}"),
            }
            quorum.close().await;
        })
        .await;
    }
}

/// A member that answers with an entry that it was to drop doesn't join: the leader would ask it for ever.
#[compio::test]
async fn test_leader_refuses_a_member_that_does_not_drop_its_last_entry() {
    simulate(async |env| {
        answer_truncates(&env, |_| entry_id(3, 4));
        let quorum = Leading::new(&env, 0, &[1, 1, 1, 1, 2, 4]).await;
        let err = quorum.agree(&[1, 1, 1, 1, 3], None).await.unwrap_err();
        assert!(
            matches!(err, ShardError::FollowerDiverged { head_offset: 4 }),
            "{err}"
        );
        assert_eq!(requests(&env), [(2, 4)]);
        quorum.close().await;
    })
    .await;
}

/// The leader trimmed the entries that come after those of the member, which needs a snapshot. Until it is there,
/// the member keeps the entries that both may have, which it acknowledged: the leader may have committed them with
/// it alone. So it does once it dropped the others, and also if no leader told it that they are committed.
#[compio::test]
async fn test_leader_leaves_a_member_behind_its_log_its_entries_for_a_snapshot() {
    let cases: [(&[i64], &[_]); 2] = [(&[1, 1, 1, 1], &[]), (&[1, 1, 1, 1, 3], &[(2, 4)])];
    for (member, asked) in cases {
        for commit_offset in [None, Some(INVALID_OFFSET), Some(2)] {
            simulate(async |env| {
                truncate_log_of(&env, member);
                let quorum = Leading::new(&env, 6, &[2, 2, 4]).await;
                let agreed = quorum.agree(member, commit_offset).await.unwrap();
                assert_eq!(agreed, INVALID_OFFSET, "{member:?}, {commit_offset:?}");
                assert_eq!(requests(&env), asked, "{member:?}, {commit_offset:?}");
                quorum.close().await;
            })
            .await;
        }
    }
}

/// The member dropped its whole log, and its database holds the entries up to 3. It gets the next ones if the
/// leader still has them, and a snapshot otherwise.
#[compio::test]
async fn test_leader_goes_on_after_the_database_of_a_member_that_drops_its_whole_log() {
    let cases: [(i64, &[i64], i64); 3] = [
        (0, &[1, 1, 1, 1, 2, 4], 3),
        (4, &[2, 4], 3),
        (5, &[2, 4], INVALID_OFFSET),
    ];
    for (first, leader, agreed) in cases {
        simulate(async |env| {
            answer_truncates(&env, |_| entry_id(INVALID_TERM, 3));
            let quorum = Leading::new(&env, first, leader).await;
            let result = quorum.agree(&[1, 1, 1, 1, 3], Some(3)).await.unwrap();
            assert_eq!(result, agreed, "{first}");
            assert_eq!(requests(&env).len(), 1, "{first}");
            quorum.close().await;
        })
        .await;
    }
}

/// A caller that goes away, as for a new term, ends the wait for the answer to any of the questions.
#[compio::test]
async fn test_leader_stops_asking_once_nobody_waits() {
    simulate(async |env| {
        let quorum = Leading::new(&env, 0, &[1, 1, 2, 2, 4, 6]).await;
        let provider = Rc::downgrade(&env.replication_provider);
        answer_truncates(&env, move |_| {
            // But not the next one
            provider.upgrade().unwrap().block_truncate.set(true);
            entry_id(3, 3)
        });
        let (ctx, head) = (CancellationToken::new(), entry_id(5, 4));
        let agreeing = (quorum.quorum).agree(&ctx, "f1", SHARD, &head, None);
        let goes_away = async {
            env.eventually(async || requests(&env).len() == 2).await;
            ctx.cancel();
        };
        let (agreed, ()) = join(agreeing, goes_away).await;
        let err = agreed.unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        assert_eq!(requests(&env), [(4, 4), (2, 3)]);
        quorum.close().await;
    })
    .await;
}

/// Nor does it ask once more if the caller goes away just as a member answers.
#[compio::test]
async fn test_leader_asks_nothing_more_once_its_caller_is_gone() {
    simulate(async |env| {
        let quorum = Leading::new(&env, 0, &[1, 1, 2, 2, 4, 6]).await;
        let (ctx, head) = (CancellationToken::new(), entry_id(5, 4));
        let gone = ctx.clone();
        answer_truncates(&env, move |_| {
            gone.cancel();
            entry_id(3, 3)
        });
        let agreed = (quorum.quorum).agree(&ctx, "f1", SHARD, &head, None).await;
        let err = agreed.unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        assert_eq!(requests(&env), [(4, 4)]);
        quorum.close().await;
    })
    .await;
}

/// A leader that leads term [`TERM`], alone, for the tests of where it agrees with a member.
struct Leading {
    quorum: Quorum<SimFs, FakeReplicationProvider>,
    log: Log,
    db: Db<SimFs>,
}

impl Leading {
    /// The one whose log has an entry of each of `terms` from the offset `first` on, which are committed.
    async fn new(env: &Env, first: i64, terms: &[i64]) -> Self {
        for (&term, offset) in terms.iter().zip(first..) {
            env.append(&entry(term, offset, 10)).await;
        }
        let (shard, (log, db, mut commit)) = env.open_files().await;
        let head = log.last_entry_id().await.unwrap();
        commit.commit(head.offset);
        let ctx = CancellationToken::new();
        let (quorum, _) = Quorum::new(ctx, &shard.inner.context, TERM, &log, commit, head, 3);
        Leading { quorum, log, db }
    }

    /// Where it agrees with a member whose log has an entry of each of `terms`, and that reports
    /// `commit_offset`.
    async fn agree(&self, terms: &[i64], commit_offset: Option<i64>) -> Result<i64, ShardError> {
        let ctx = CancellationToken::new();
        let head = last_entry(terms);
        let agreed = (self.quorum).agree(&ctx, "f1", SHARD, &head, commit_offset);
        agreed.await
    }

    async fn close(self) {
        self.quorum.close().await.unwrap();
        close_files(self.log, self.db).await.unwrap();
    }
}

/// Has the followers truncate a log with an entry of each of `terms`, and answer with the last one left.
fn truncate_log_of(env: &Env, terms: &[i64]) {
    let mut terms = terms.to_vec();
    answer_truncates(env, move |request| {
        let head = &request.head_entry_id;
        let kept = usize::try_from(head.offset + 1).unwrap();
        assert!(
            kept <= terms.len(),
            "the leader names an entry past the end of the log"
        );
        terms.truncate(kept);
        while head.term != INVALID_TERM && terms.last().is_some_and(|term| *term > head.term) {
            terms.pop();
        }
        last_entry(&terms)
    });
}

/// Has the followers answer each truncation with the entry that `answer` gives.
fn answer_truncates(env: &Env, mut answer: impl FnMut(&TruncateRequest) -> EntryId + 'static) {
    *env.replication_provider.truncate.borrow_mut() = Box::new(move |_, request| {
        Ok(TruncateResponse {
            head_entry_id: answer(request).into(),
            ..TruncateResponse::default()
        })
    });
}

/// The last entry of a log with an entry of each of `terms`, from the offset 0 on.
fn last_entry(terms: &[i64]) -> EntryId {
    let offset = i64::try_from(terms.len()).unwrap() - 1;
    entry_id(terms.last().copied().unwrap_or(INVALID_TERM), offset)
}

/// The entries that the followers were asked to truncate their logs to.
fn requests(env: &Env) -> Vec<(i64, i64)> {
    let truncates = env.replication_provider.truncates.borrow();
    let heads = truncates.iter().map(|(_, request)| &request.head_entry_id);
    heads.map(|head| (head.term, head.offset)).collect()
}

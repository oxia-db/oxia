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

//! The tests of which entries a member drops for its leader. Go's member goes by the offset alone, so
//! they are not in the Go tests.

use oxia_ds_db::tests::poll_now;
use oxia_ds_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_proto::replication::Append;

use super::fixtures::*;
use crate::error::ShardError;
use crate::log::tests::{append_all, entry_id};
use crate::tests::called;
use crate::{Role, ShardReplication};

/// The member led term 3, and nobody got its entry. The leader of term 5 has one of term 2 at the same
/// offset, which is committed. The member drops its own, and takes the one of the leader.
#[compio::test]
async fn test_follower_truncate_drops_an_entry_of_a_later_term_at_the_offset_of_the_leaders() {
    simulate(async |env| {
        let fc = fenced_with(&env, &[1, 1, 1, 1, 3], 5).await;
        assert_eq!(truncate_to(&fc, 5, (2, 4)).await.unwrap(), (1, 3));
        take_entry(&env, &fc, 5, (2, 4)).await;
        assert_eq!(terms(&fc).await, [1, 1, 1, 1, 2]);
        fc.close().await;
    })
    .await;
}

/// What a member keeps of its log, and whether it follows the leader at once: it does if its last entry is
/// one of the leader for sure.
#[compio::test]
async fn test_follower_truncate_keeps_the_entries_that_the_leader_can_have() {
    let none = (INVALID_TERM, INVALID_OFFSET);
    let cases: [(&[i64], _, _, _); 7] = [
        // The entry of the leader, and one before it, of the same term
        (&[1, 1, 2, 2, 3], (2, 3), (2, 3), Role::Follower),
        (&[1, 1, 2, 3, 3], (2, 3), (2, 2), Role::Follower),
        // Entries of an earlier term: the leader can have others
        (&[1, 1, 3, 3], (2, 3), (1, 1), Role::Fenced),
        (&[1, 1, 1, 3], (2, 2), (1, 2), Role::Fenced),
        // None
        (&[3, 3], (2, 1), none, Role::Follower),
        (&[3, 3], none, none, Role::Follower),
        // The leader names no term, as at the commit offset of the member: the offset alone counts
        (&[1, 3, 3], (INVALID_TERM, 1), (3, 1), Role::Follower),
    ];
    for (log, head, last, role) in cases {
        simulate(async |env| {
            let fc = fenced_with(&env, log, 5).await;
            let truncated = truncate_to(&fc, 5, head).await.unwrap();
            assert_eq!(truncated, last, "{log:?} to {head:?}");
            assert_eq!(fc.settled_role().await, role, "{log:?} to {head:?}");
            let kept = usize::try_from(last.1 + 1).unwrap();
            assert_eq!(terms(&fc).await, log[..kept], "{log:?} to {head:?}");
            fc.close().await;
        })
        .await;
    }
}

/// Members of an odd term led it, and nobody got their entries. This one led two of them, so each time its
/// last entry is one that the leader doesn't have. The leader asks again until it has that entry: only then
/// does the member follow it, and refuse to truncate any more. The same after a stream that had no entry.
#[compio::test]
async fn test_follower_truncates_again_until_the_leader_has_its_last_entry() {
    for after_a_stream in [false, true] {
        simulate(async |env| {
            let fc = fenced_with(&env, &[1, 1, 2, 3, 5], 7).await;
            if after_a_stream {
                env.append_entries(&fc, 7).end().await.unwrap();
            }
            for (head, last, role) in [
                ((4, 4), (3, 3), Role::Fenced),
                ((2, 3), (2, 2), Role::Follower),
            ] {
                assert_eq!(truncate_to(&fc, 7, head).await.unwrap(), last);
                assert_eq!(fc.settled_role().await, role);
            }
            let err = truncate_to(&fc, 7, (2, 2)).await.unwrap_err();
            assert!(matches!(err, ShardError::RoleInvalid { .. }), "{err}");
            assert_eq!(terms(&fc).await, [1, 1, 2]);
            fc.close().await;
        })
        .await;
    }
}

/// The leader is gone before it hears the answer. The member has truncated its log all the same, stays fenced,
/// and tells its new last entry to the next new term, of the same number or a later one, whose leader goes on
/// from there.
#[compio::test]
async fn test_follower_truncates_for_a_leader_that_is_gone() {
    for term in [7, 8] {
        simulate(async |env| {
            let fc = fenced_with(&env, &[1, 1, 2, 3, 5], 7).await;
            let mut truncating = called(&fc, async |fc| fc.truncate(7, entry_id(4, 4)).await);
            assert!(poll_now(&mut truncating).is_pending());
            drop(truncating);
            let fencing = called(&fc, async move |fc| new_term(fc, term).await);
            let fenced = fencing.await.unwrap();
            assert_eq!(head(&fenced), (3, 3));
            assert_eq!(truncate_to(&fc, term, (2, 3)).await.unwrap(), (2, 2));
            assert_eq!(fc.settled_role().await, Role::Follower);
            assert_eq!(terms(&fc).await, [1, 1, 2]);
            fc.close().await;
        })
        .await;
    }
}

/// A leader that names an entry past the end of the log of the member is one that takes the answer without a
/// look, as Go's: the member refuses it, as Go's does, and drops nothing. It could follow it with an entry
/// that it doesn't have.
#[compio::test]
async fn test_follower_refuses_a_truncate_past_the_end_of_its_log() {
    simulate(async |env| {
        let fc = fenced_with(&env, &[1, 1, 3], 5).await;
        let err = truncate_to(&fc, 5, (2, 3)).await.unwrap_err();
        assert!(
            err.to_string()
                .starts_with("failed to truncate wal. truncate-offset: 3 - wal-last-offset: 2: "),
            "{err}"
        );
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(terms(&fc).await, [1, 1, 3]);
        fc.close().await;
    })
    .await;
}

/// The log of the member starts after what its database holds, as a snapshot brought it, and the leader has
/// none of its entries: they all go. It answers with the offset of the database, and goes on after it.
#[compio::test]
async fn test_follower_truncate_drops_the_whole_log_after_its_database() {
    simulate(async |env| {
        env.write_db(1, 0..4).await;
        let fc = env.open().await;
        append(&fc, 3, 4..6).await;
        new_term(&fc, 5).await.unwrap();
        let truncated = truncate_to(&fc, 5, (2, 5)).await.unwrap();
        assert_eq!(truncated, (INVALID_TERM, 3));
        take_entry(&env, &fc, 5, (2, 4)).await;
        assert_eq!(terms(&fc).await, [2]);
        fc.close().await;
    })
    .await;
}

/// The member applied an entry of a later term than the leader's: it was committed, so one of the two is
/// wrong. It drops nothing.
#[compio::test]
async fn test_follower_truncate_refuses_to_drop_an_applied_entry_of_a_later_term() {
    simulate(async |env| {
        env.write_log(3, 0..3).await;
        env.write_db(3, 0..2).await;
        let fc = env.open().await;
        new_term(&fc, 5).await.unwrap();
        let err = truncate_to(&fc, 5, (2, 2)).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TruncateBelowCommitOffset {
                    offset: INVALID_OFFSET,
                    commit_offset: 1
                }
            ),
            "{err}"
        );
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(terms(&fc).await, [3, 3, 3]);
        fc.close().await;
    })
    .await;
}

/// A member whose log has an entry of each of `terms`, fenced in `term`.
async fn fenced_with(env: &Env, terms: &[i64], term: i64) -> Fc {
    let fc = env.open().await;
    let entries = terms.iter().zip(0..);
    append_all(&fc.wal().await, entries.map(|(&t, o)| entry(t, o))).await;
    new_term(&fc, term).await.unwrap();
    fc
}

/// Has the leader of `term` keep the entries up to the one of the term and the offset `head`. Returns those
/// of the last one left.
async fn truncate_to(fc: &Fc, term: i64, head: (i64, i64)) -> Result<(i64, i64), ShardError> {
    let last = fc.truncate(term, entry_id(head.0, head.1)).await?;
    Ok((last.term, last.offset))
}

/// The member takes the entry of the leader of `term` that is of this term and offset, and follows it.
async fn take_entry(env: &Env, fc: &Fc, term: i64, (entry_term, offset): (i64, i64)) {
    let stream = env.append_entries(fc, term);
    let append = Append {
        term,
        entry: entry(entry_term, offset).into(),
        commit_offset: INVALID_OFFSET,
        previous_entry_crc: Some(0),
        ..Append::default()
    };
    stream.add_request(append).await;
    assert_eq!(stream.get_response().await, offset);
    stream.end().await.unwrap();
    assert_eq!(fc.settled_role().await, Role::Follower);
}

/// The term of each entry of the log.
async fn terms(fc: &Fc) -> Vec<i64> {
    let log = fc.log().await;
    let mut terms = Vec::new();
    for offset in log.start_offset()..=log.durable_offset() {
        terms.push(log.entry_id(offset).await.unwrap().term);
    }
    terms
}

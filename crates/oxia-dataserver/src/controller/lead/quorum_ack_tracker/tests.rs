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

use std::cell::Cell;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use oxia_common::metric::{KeyValue, Unit, gather, new_sync_gauge};
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;

use super::*;
use crate::controller::lead::leader_controller::LeaderError;
use crate::controller::lead::leader_controller::tests::{
    Env as LeaderEnv, Lc, become_leader, new_term, simulate as leader_simulate,
};
use crate::db::INVALID_OFFSET;
use crate::db::tests::{WakeCounter, get, get_value, poll_now, put, puts};

#[test]
fn test_quorum_ack_tracker_no_follower() {
    let tracker = QuorumAckTracker::new(1, 1, INVALID_OFFSET);
    assert_eq!(tracker.head_offset(), 1);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    tracker.advance_head_offset(5);
    assert_eq!(tracker.head_offset(), 5);
    assert_eq!(tracker.commit_offset(), 5);

    tracker.advance_head_offset(6);
    assert_eq!(tracker.head_offset(), 6);
    assert_eq!(tracker.commit_offset(), 6);

    // The head offset can't go back in time
    tracker.advance_head_offset(2);
    assert_eq!(tracker.head_offset(), 6);
    assert_eq!(tracker.commit_offset(), 6);
}

#[test]
fn test_quorum_ack_tracker_rf2() {
    let tracker = QuorumAckTracker::new(2, 1, INVALID_OFFSET);
    assert_eq!(tracker.head_offset(), 1);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    tracker.advance_head_offset(2);
    assert_eq!(tracker.head_offset(), 2);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    c1.ack(2);
    assert_eq!(tracker.head_offset(), 2);
    assert_eq!(tracker.commit_offset(), 2);
}

#[test]
fn test_quorum_ack_tracker_ack_beyond_head() {
    let tracker = QuorumAckTracker::new(2, 1, INVALID_OFFSET);
    tracker.advance_head_offset(2);
    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();

    // The ack of an entry that the leader never wrote is ignored: it commits
    // none of the entries that exist, and doesn't move the cursor past the
    // head
    c1.ack(100);
    assert_eq!(tracker.head_offset(), 2);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    // A later ack of the head still commits: the one out of range left the
    // cursor where it was
    c1.ack(2);
    assert_eq!(tracker.commit_offset(), 2);
}

#[test]
fn test_quorum_ack_tracker_rf3() {
    let tracker = QuorumAckTracker::new(3, 1, INVALID_OFFSET);
    assert_eq!(tracker.head_offset(), 1);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    tracker.advance_head_offset(2);
    assert_eq!(tracker.head_offset(), 2);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    let mut c2 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();

    c1.ack(2);
    assert_eq!(tracker.head_offset(), 2);
    assert_eq!(tracker.commit_offset(), 2);

    c2.ack(2);
    assert_eq!(tracker.head_offset(), 2);
    assert_eq!(tracker.commit_offset(), 2);
}

#[test]
fn test_quorum_ack_tracker_rf5() {
    let tracker = QuorumAckTracker::new(5, 1, INVALID_OFFSET);
    assert_eq!(tracker.head_offset(), 1);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    tracker.advance_head_offset(2);
    assert_eq!(tracker.head_offset(), 2);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    let mut c2 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    let mut c3 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    let mut c4 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();

    c1.ack(2);
    assert_eq!(tracker.head_offset(), 2);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    c2.ack(2);
    assert_eq!(tracker.head_offset(), 2);
    assert_eq!(tracker.commit_offset(), 2);

    c3.ack(2);
    assert_eq!(tracker.head_offset(), 2);
    assert_eq!(tracker.commit_offset(), 2);

    c4.ack(2);
    assert_eq!(tracker.head_offset(), 2);
    assert_eq!(tracker.commit_offset(), 2);
}

#[test]
fn test_quorum_ack_tracker_max_cursors() {
    let tracker = QuorumAckTracker::new(3, 1, INVALID_OFFSET);
    tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    tracker.new_cursor_acker(INVALID_OFFSET).unwrap();

    let err = tracker.new_cursor_acker(INVALID_OFFSET).unwrap_err();
    assert_eq!(
        err,
        QuorumAckError::TooManyCursors {
            replication_factor: 3
        }
    );
    assert_eq!(
        err.to_string(),
        "too many cursors for a replication factor of 3"
    );
}

/// A replication factor of 0, that of a request that leaves it unset, commits
/// as one of 1: the acks of its cursors commit nothing, as Go's count of an
/// entry never equals the 0 acks required, and the commit offset follows the
/// head offset. It leaves room for any number of cursors, as Go's unsigned
/// arithmetic does.
#[test]
fn test_quorum_ack_tracker_replication_factor_zero() {
    let tracker = QuorumAckTracker::new(0, 1, INVALID_OFFSET);
    let mut acker = tracker.new_cursor_acker(0).unwrap();
    acker.ack(1);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    tracker.advance_head_offset(2);
    assert_eq!(tracker.commit_offset(), 2);

    for _ in 0..20 {
        let mut acker = tracker.new_cursor_acker(2).unwrap();
        acker.ack(2);
    }
    assert_eq!(tracker.commit_offset(), 2);
}

/// As Go's, a tracker made with its head offset below its commit offset, which
/// the leader never makes, starts with no pending entry, and the entries past
/// both commit as usual.
#[test]
fn test_quorum_ack_tracker_head_below_commit() {
    let tracker = QuorumAckTracker::new(3, 1, 5);
    assert_eq!(tracker.head_offset(), 1);
    assert_eq!(tracker.commit_offset(), 5);

    tracker.advance_head_offset(6);
    let mut acker = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    acker.ack(6);
    assert_eq!(tracker.commit_offset(), 6);
}

#[test]
fn test_quorum_ack_tracker_next_offset() {
    let tracker = QuorumAckTracker::new(3, 4, 2);
    assert_eq!(tracker.peek_next_offset(), 5);
    assert_eq!(tracker.peek_next_offset(), 5);
    assert_eq!(tracker.next_offset(), 5);
    assert_eq!(tracker.next_offset(), 6);

    // It runs ahead of the head offset, which the syncs advance
    assert_eq!(tracker.head_offset(), 4);
    assert_eq!(tracker.peek_next_offset(), 7);
}

#[test]
fn test_quorum_ack_tracker_wait_for_head_offset() {
    let tracker = QuorumAckTracker::new(1, 1, INVALID_OFFSET);
    assert_eq!(tracker.head_offset(), 1);

    let mut waiter = tracker.waiter();
    let (wakes, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(waiter.wait_for_head_offset(4));
    assert!(wait.as_mut().poll(&mut cx).is_pending());

    // An advance short of it wakes it, to wait again
    tracker.advance_head_offset(3);
    assert_eq!(wakes.count(), 1);
    assert!(wait.as_mut().poll(&mut cx).is_pending());

    tracker.advance_head_offset(4);
    assert_eq!(wakes.count(), 2);
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
}

#[test]
fn test_quorum_ack_tracker_wait_for_commit_offset() {
    let tracker = QuorumAckTracker::new(3, 1, INVALID_OFFSET);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);
    tracker.advance_head_offset(2);
    tracker.advance_head_offset(3);
    tracker.advance_head_offset(4);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    let mut waiter = tracker.waiter();
    let (wakes, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(waiter.wait_for_commit_offset(2));
    assert!(wait.as_mut().poll(&mut cx).is_pending());

    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    c1.ack(2);
    assert_eq!(wakes.count(), 1);
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    assert_eq!(tracker.commit_offset(), 2);
}

/// With no follower, a wait for the commit offset ends once the head offset
/// reaches it, where Go's ends at once: a tracker made with a head offset past
/// its commit offset keeps that commit offset until the head offset advances.
#[test]
fn test_quorum_ack_tracker_wait_for_commit_offset_without_followers() {
    let tracker = QuorumAckTracker::new(1, 3, 1);
    let mut waiter = tracker.waiter();
    let (wakes, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    {
        let mut wait = pin!(waiter.wait_for_commit_offset(3));
        assert!(wait.as_mut().poll(&mut cx).is_pending());

        tracker.advance_head_offset(4);
        assert_eq!(tracker.commit_offset(), 4);
        assert_eq!(wakes.count(), 1);
        assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    }

    // An entry past the head offset, which the leader hasn't synced yet
    let mut wait = pin!(waiter.wait_for_commit_offset(5));
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    tracker.advance_head_offset(5);
    assert_eq!(wakes.count(), 2);
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
}

#[test]
fn test_quorum_ack_tracker_adding_cursors_rf3() {
    let tracker = QuorumAckTracker::new(3, 10, 5);
    assert_eq!(tracker.head_offset(), 10);
    assert_eq!(tracker.commit_offset(), 5);

    let err = tracker.new_cursor_acker(11).unwrap_err();
    assert_eq!(
        err,
        QuorumAckError::AckOffsetPastHead {
            ack_offset: 11,
            head_offset: 10
        }
    );
    assert_eq!(
        err.to_string(),
        "the ack offset 11 is past the head offset 10"
    );

    let _c1 = tracker.new_cursor_acker(7).unwrap();
    assert_eq!(tracker.head_offset(), 10);
    assert_eq!(tracker.commit_offset(), 7);

    let _c2 = tracker.new_cursor_acker(9).unwrap();
    assert_eq!(tracker.head_offset(), 10);
    assert_eq!(tracker.commit_offset(), 9);
}

#[test]
fn test_no_op_cursor_acker_does_not_affect_quorum() {
    let tracker = QuorumAckTracker::new(3, 1, INVALID_OFFSET);
    assert_eq!(tracker.head_offset(), 1);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    tracker.advance_head_offset(2);
    tracker.advance_head_offset(3);

    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    let mut no_op = new_no_op_cursor_acker();

    no_op.ack(2);
    no_op.ack(3);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    c1.ack(2);
    assert_eq!(tracker.commit_offset(), 2);
}

#[test]
fn test_quorum_ack_tracker_adding_cursors_rf5() {
    let tracker = QuorumAckTracker::new(5, 10, 5);
    assert_eq!(tracker.head_offset(), 10);
    assert_eq!(tracker.commit_offset(), 5);

    let err = tracker.new_cursor_acker(11).unwrap_err();
    assert!(
        matches!(err, QuorumAckError::AckOffsetPastHead { .. }),
        "{err}"
    );

    let _c1 = tracker.new_cursor_acker(7).unwrap();
    assert_eq!(tracker.head_offset(), 10);
    assert_eq!(tracker.commit_offset(), 5);

    let _c2 = tracker.new_cursor_acker(9).unwrap();
    assert_eq!(tracker.head_offset(), 10);
    assert_eq!(tracker.commit_offset(), 7);
}

#[test]
fn test_quorum_ack_tracker_clear_pending() {
    let tracker = QuorumAckTracker::new(5, 10, 5);
    let mut waiter = tracker.waiter();
    let (wakes, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(waiter.wait_for_commit_offset(6));
    assert!(wait.as_mut().poll(&mut cx).is_pending());

    tracker.close();
    assert_eq!(wakes.count(), 1);
    assert_eq!(
        wait.as_mut().poll(&mut cx),
        Poll::Ready(Err(QuorumAckError::Closed))
    );
    assert_eq!(
        QuorumAckError::Closed.to_string(),
        "the tracker of the acknowledgments is closed"
    );
}

/// The close fails the waits, those for the head offset too, where Go's end
/// without an error, and every wait after it, of what happened already too.
/// The head offset stays where it was.
#[test]
fn test_quorum_ack_tracker_close_fails_the_waits() {
    let tracker = QuorumAckTracker::new(3, 1, INVALID_OFFSET);
    let (mut head, mut head_or_commit) = (tracker.waiter(), tracker.waiter());
    let (wakes, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let mut head_wait = pin!(head.wait_for_head_offset(2));
    let mut head_or_commit_wait =
        pin!(head_or_commit.wait_for_head_offset_or_commit_advance(2, INVALID_OFFSET));
    assert!(head_wait.as_mut().poll(&mut cx).is_pending());
    assert!(head_or_commit_wait.as_mut().poll(&mut cx).is_pending());

    tracker.close();
    assert_eq!(wakes.count(), 2);
    let closed = Poll::Ready(Err(QuorumAckError::Closed));
    assert_eq!(head_wait.as_mut().poll(&mut cx), closed);
    assert_eq!(head_or_commit_wait.as_mut().poll(&mut cx), closed);

    tracker.advance_head_offset(2);
    assert_eq!(tracker.head_offset(), 1);
    let mut waiter = tracker.waiter();
    assert_eq!(poll_now(waiter.wait_for_head_offset(1)), closed);
    assert_eq!(
        poll_now(waiter.wait_for_commit_offset(INVALID_OFFSET)),
        closed
    );
}

/// Dropping the tracker closes it: the waits that it leaves fail, and the
/// acks of its cursors change nothing.
#[test]
fn test_quorum_ack_tracker_drop_fails_the_waits() {
    let tracker = QuorumAckTracker::new(3, 1, INVALID_OFFSET);
    let mut acker = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    let mut waiter = tracker.waiter();
    let (wakes, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(waiter.wait_for_commit_offset(1));
    assert!(wait.as_mut().poll(&mut cx).is_pending());

    drop(tracker);
    assert_eq!(wakes.count(), 1);
    assert_eq!(
        wait.as_mut().poll(&mut cx),
        Poll::Ready(Err(QuorumAckError::Closed))
    );
    acker.ack(1);
}

/// A wait for an entry that is committed ends while another waits for a later
/// one, which began first.
#[test]
fn test_quorum_ack_tracker_out_of_order_wait() {
    let tracker = QuorumAckTracker::new(3, 1, INVALID_OFFSET);
    for offset in 2..=5 {
        tracker.advance_head_offset(offset);
    }

    let mut first = tracker.waiter();
    let (_, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let mut pending = pin!(first.wait_for_commit_offset(5));
    assert!(pending.as_mut().poll(&mut cx).is_pending());

    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    c1.ack(2);
    assert_eq!(tracker.commit_offset(), 2);

    // The entry 2 is committed: the wait for it ends, though the one for the
    // entry 5 still waits
    let mut second = tracker.waiter();
    assert_eq!(
        poll_now(second.wait_for_commit_offset(2)),
        Poll::Ready(Ok(()))
    );
    assert!(pending.as_mut().poll(&mut cx).is_pending());

    for offset in 3..=5 {
        c1.ack(offset);
    }
    assert_eq!(pending.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
}

/// The acks that commit entries wake each waiter once, and run none of them:
/// the task of a waiter runs it once its core polls it.
#[test]
fn test_cursor_acker_ack_wakes_each_waiter_once() {
    let tracker = QuorumAckTracker::new(2, 1, INVALID_OFFSET);
    tracker.advance_head_offset(2);
    tracker.advance_head_offset(3);

    let (mut first, mut second) = (tracker.waiter(), tracker.waiter());
    let (first_wakes, first_waker) = counting_waker();
    let (second_wakes, second_waker) = counting_waker();
    let mut first_cx = Context::from_waker(&first_waker);
    let mut second_cx = Context::from_waker(&second_waker);
    let mut first_wait = pin!(first.wait_for_commit_offset(2));
    let mut second_wait = pin!(second.wait_for_commit_offset(3));
    assert!(first_wait.as_mut().poll(&mut first_cx).is_pending());
    assert!(second_wait.as_mut().poll(&mut second_cx).is_pending());

    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    c1.ack(2);
    c1.ack(3);
    assert_eq!(tracker.commit_offset(), 3);
    assert_eq!([first_wakes.count(), second_wakes.count()], [1, 1]);
    assert_eq!(first_wait.as_mut().poll(&mut first_cx), Poll::Ready(Ok(())));
    assert_eq!(
        second_wait.as_mut().poll(&mut second_cx),
        Poll::Ready(Ok(()))
    );
}

#[test]
fn test_quorum_ack_tracker_callbacks_off_the_ack_path() {
    for n in 1..=30 {
        leader_simulate(async |env| {
            let lc = cold_leader(&env).await;
            env.fs.pause_at(n);
            let first = lc.propose_write(puts(vec![put("k", "1")])).await.unwrap();
            let second = lc.propose_write(puts(vec![put("k", "2")])).await.unwrap();
            let second = second.await.unwrap();
            let first = first.await.unwrap();

            let first = first.puts[0].version.as_option().unwrap();
            let second = second.puts[0].version.as_option().unwrap();
            assert_eq!(second.version_id, first.version_id + 1, "{n}");
            assert_eq!(first.modifications_count, 1, "{n}");
            assert_eq!(second.modifications_count, 2, "{n}");
            assert_eq!(lc.value_of(b"k").await.as_deref(), Some(&b"2"[..]), "{n}");
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_quorum_ack_tracker_close_waits_for_in_flight_callback() {
    let mut in_flight = 0;
    for n in 1..=30 {
        leader_simulate(async |env| {
            let lc = cold_leader(&env).await;
            let ops = env.fs.ops();
            env.fs.pause_at(n);
            let done = Rc::new(Cell::new(false));
            let written = env.runtime.spawn({
                let (lc, done) = (Rc::clone(&lc), Rc::clone(&done));
                async move {
                    let written = lc.write(puts(vec![put("k", "1")])).await;
                    done.set(true);
                    written
                }
            });
            while env.fs.ops() - ops + 1 < n && !done.get() {
                yield_now().await;
            }
            let closing = !done.get();
            lc.close().await.unwrap();
            let written = written.await;
            let db = env.open_db().await;
            let stored = get(&db, &get_value("k")).await.unwrap().value;
            db.close().await.unwrap();
            match written {
                Ok(_) => {
                    assert_eq!(stored.as_deref(), Some(&b"1"[..]), "{n}");
                    in_flight += usize::from(closing);
                }
                Err(err) => {
                    assert!(
                        matches!(err, LeaderError::NotApplied { .. } | LeaderError::NotLeader),
                        "{n}: {err}"
                    );
                    assert_eq!(stored.as_deref(), Some(&b"0"[..]), "{n}");
                }
            }
        });
    }
    assert!(in_flight > 0);
}

/// The acks are cumulative: one ack confirms every entry up to its offset, so
/// that a follower acknowledges what a sync of its log wrote with one message.
#[test]
fn test_quorum_ack_tracker_cumulative_ack() {
    let tracker = QuorumAckTracker::new(3, 1, INVALID_OFFSET);
    for offset in 2..=5 {
        tracker.advance_head_offset(offset);
    }
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();

    // One ack confirms all the entries up to its offset
    c1.ack(3);
    assert_eq!(tracker.commit_offset(), 3);

    // Stale and duplicate acks change nothing
    c1.ack(2);
    c1.ack(3);
    assert_eq!(tracker.commit_offset(), 3);

    c1.ack(5);
    assert_eq!(tracker.commit_offset(), 5);
}

/// With five replicas, the cumulative acks of two cursors combine by offset:
/// the commit offset advances only to what a majority confirmed.
#[test]
fn test_quorum_ack_tracker_cumulative_ack_quorum() {
    let tracker = QuorumAckTracker::new(5, 1, INVALID_OFFSET);
    for offset in 2..=5 {
        tracker.advance_head_offset(offset);
    }

    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    let mut c2 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();

    // Two acks are required: one cursor alone commits nothing
    c1.ack(5);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);

    // The second cursor confirms up to 3 only: that becomes the commit offset
    c2.ack(3);
    assert_eq!(tracker.commit_offset(), 3);

    c2.ack(5);
    assert_eq!(tracker.commit_offset(), 5);
}

/// A waiter at the head of the log wakes when the commit offset advances,
/// though no new entry is written.
#[test]
fn test_quorum_ack_tracker_wait_for_head_offset_or_commit_advance() {
    let tracker = QuorumAckTracker::new(3, 0, INVALID_OFFSET);
    let mut waiter = tracker.waiter();
    let (wakes, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    {
        let mut wait = pin!(waiter.wait_for_head_offset_or_commit_advance(1, INVALID_OFFSET));
        assert!(wait.as_mut().poll(&mut cx).is_pending());

        // The quorum's ack of the entry 0 advances the commit offset with no
        // new entry: the waiter wakes
        let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
        c1.ack(0);
        assert_eq!(tracker.commit_offset(), 0);
        assert_eq!(wakes.count(), 1);
        assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    }

    // A commit offset that advanced already ends the wait at once
    let wait = poll_now(waiter.wait_for_head_offset_or_commit_advance(1, INVALID_OFFSET));
    assert_eq!(wait, Poll::Ready(Ok(())));

    // A new entry ends it too
    let mut wait = pin!(waiter.wait_for_head_offset_or_commit_advance(1, 0));
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    tracker.advance_head_offset(1);
    assert_eq!(wakes.count(), 2);
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
}

/// A closed tracker doesn't count the acks of its cursors anymore.
#[test]
fn test_cursor_acker_ack_after_tracker_close() {
    let tracker = QuorumAckTracker::new(3, 1, INVALID_OFFSET);
    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();

    tracker.close();
    c1.ack(1);
    assert_eq!(tracker.commit_offset(), INVALID_OFFSET);
}

/// A wait that drops while it waits leaves its waiter as it was: the next wait
/// of the waiter ends once the offsets reach it.
#[test]
fn test_progress_waiter_wait_dropped_while_pending() {
    let tracker = QuorumAckTracker::new(3, 1, INVALID_OFFSET);
    let mut waiter = tracker.waiter();
    assert!(poll_now(waiter.wait_for_commit_offset(1)).is_pending());

    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    c1.ack(1);
    assert_eq!(
        poll_now(waiter.wait_for_commit_offset(1)),
        Poll::Ready(Ok(()))
    );
}

/// A wait that another task polls again wakes that task, the last one.
#[test]
fn test_progress_waiter_wakes_the_last_task_that_polled() {
    let tracker = QuorumAckTracker::new(1, 1, INVALID_OFFSET);
    let mut waiter = tracker.waiter();
    let (first_wakes, first) = counting_waker();
    let (second_wakes, second) = counting_waker();
    let mut wait = pin!(waiter.wait_for_head_offset(2));
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&first))
            .is_pending()
    );
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&second))
            .is_pending()
    );

    tracker.advance_head_offset(2);
    assert_eq!([first_wakes.count(), second_wakes.count()], [0, 1]);
}

/// Only an advance of an offset wakes the waiters: not an advance of the head
/// offset to where it is, nor a cursor, nor an ack, that commits nothing.
#[test]
fn test_quorum_ack_tracker_wakes_only_on_progress() {
    let tracker = QuorumAckTracker::new(5, 1, INVALID_OFFSET);
    let mut waiter = tracker.waiter();
    let (wakes, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(waiter.wait_for_commit_offset(1));
    assert!(wait.as_mut().poll(&mut cx).is_pending());

    tracker.advance_head_offset(1);
    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    c1.ack(1);
    assert_eq!(wakes.count(), 0);

    let mut c2 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    c2.ack(1);
    assert_eq!(wakes.count(), 1);
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
}

/// A waiter that drops leaves the waiters: an advance wakes the others only.
#[test]
fn test_progress_waiter_drop_leaves_the_waiters() {
    let tracker = QuorumAckTracker::new(1, 1, INVALID_OFFSET);
    let wakes: [Arc<WakeCounter>; 3] = Default::default();
    let mut waiters: Vec<_> = wakes.iter().map(|_| tracker.waiter()).collect();
    for (waiter, wakes) in waiters.iter_mut().zip(&wakes) {
        let waker = Waker::from(Arc::clone(wakes));
        let wait = pin!(waiter.wait_for_head_offset(2)).poll(&mut Context::from_waker(&waker));
        assert!(wait.is_pending());
    }
    // The second one leaves
    drop(waiters.remove(1));

    tracker.advance_head_offset(2);
    let counts: Vec<usize> = wakes.iter().map(|wakes| wakes.count()).collect();
    assert_eq!(counts, [1, 0, 1]);
}

/// Once warm, the advances of the head offset, the acks, and the waits that
/// they end allocate nothing: the leader makes them for every write (D39).
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_quorum_ack_tracker_allocations() {
    let tracker = QuorumAckTracker::new(3, INVALID_OFFSET, INVALID_OFFSET);
    let mut c1 = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();
    let mut waiter = tracker.waiter();
    let (_, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let mut counts = Vec::new();
    for round in 0..2 {
        let (n, ()) = allocated_bytes(|| {
            for offset in round * 64..(round + 1) * 64 {
                let mut wait = pin!(waiter.wait_for_commit_offset(offset));
                assert!(wait.as_mut().poll(&mut cx).is_pending());
                tracker.advance_head_offset(offset);
                c1.ack(offset);
                assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
            }
        });
        counts.push(n);
    }
    assert_eq!(counts[1], 0, "{counts:?}");
}

/// A waker that counts its wakes, and its count.
fn counting_waker() -> (Arc<WakeCounter>, Waker) {
    let wakes = Arc::new(WakeCounter::default());
    (Arc::clone(&wakes), Waker::from(wakes))
}

#[test]
fn test_quorum_ack_tracker_report_offsets() {
    let gauge = |name| new_sync_gauge(name, "", Unit::NONE, &[KeyValue::new("shard", 1_i64)]);
    let series = |name: &str| format!("{name}{{shard=\"1\",otel_scope_name=\"oxia\"}}");
    let head = series("test_tracker_head_offset");
    let commit = series("test_tracker_commit_offset");

    let tracker = QuorumAckTracker::new(3, 4, 2);
    tracker.report_offsets(
        gauge("test_tracker_head_offset"),
        gauge("test_tracker_commit_offset"),
    );
    let text = gather();
    assert!(text.contains(&format!("{head} 4\n")));
    assert!(text.contains(&format!("{commit} 2\n")));

    tracker.advance_head_offset(6);
    let mut c1 = tracker.new_cursor_acker(2).unwrap();
    c1.ack(5);
    let text = gather();
    assert!(text.contains(&format!("{head} 6\n")));
    assert!(text.contains(&format!("{commit} 5\n")));

    tracker.close();
    let text = gather();
    assert!(!text.contains(&head));
    assert!(!text.contains(&commit));
}

#[test]
fn test_quorum_ack_tracker_report_offsets_no_follower() {
    let gauge = |name| new_sync_gauge(name, "", Unit::NONE, &[KeyValue::new("shard", 2_i64)]);
    let series = |name: &str| format!("{name}{{shard=\"2\",otel_scope_name=\"oxia\"}}");

    let tracker = QuorumAckTracker::new(1, 1, INVALID_OFFSET);
    tracker.report_offsets(
        gauge("test_tracker_head_offset"),
        gauge("test_tracker_commit_offset"),
    );
    tracker.advance_head_offset(3);
    let text = gather();
    assert!(text.contains(&format!("{} 3\n", series("test_tracker_head_offset"))));
    assert!(text.contains(&format!("{} 3\n", series("test_tracker_commit_offset"))));
}

async fn cold_leader(env: &LeaderEnv) -> Rc<Lc> {
    let lc = env.open().await;
    new_term(&lc, 1).await.unwrap();
    become_leader(&lc, 1, 1, &[]).await.unwrap();
    lc.write(puts(vec![put("k", "0")])).await.unwrap();
    lc.flush_db().await;
    lc.close().await.unwrap();
    let lc = env.open_cold().await;
    new_term(&lc, 2).await.unwrap();
    become_leader(&lc, 2, 1, &[]).await.unwrap();
    lc
}

async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}

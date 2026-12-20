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

#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;

use super::fixtures::{cold_leader, counting_waker, yield_now};
use crate::controller::lead::leader_controller::LeaderError;
use crate::controller::lead::leader_controller::tests::simulate as leader_simulate;
use crate::controller::lead::quorum_ack_tracker::quorum_ack_tracker::*;
use crate::db::INVALID_OFFSET;
use crate::db::tests::{WakeCounter, get, get_value, poll_now, put, puts};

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
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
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

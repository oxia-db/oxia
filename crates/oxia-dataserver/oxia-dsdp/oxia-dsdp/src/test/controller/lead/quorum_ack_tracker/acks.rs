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

use std::pin::pin;
use std::task::{Context, Poll};

use oxia_metrics::{KeyValue, Unit, gather, new_sync_gauge};

use super::fixtures::counting_waker;
use crate::controller::lead::quorum_ack_tracker::quorum_ack_tracker::*;
use crate::error::QuorumAckError;
use oxia_db::INVALID_OFFSET;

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

/// The offsets taken after one whose entry the log dropped are given back, down
/// to the head offset, which never goes back. Not in the Go tests.
#[test]
fn test_quorum_ack_tracker_rewind_next_offset() {
    let tracker = QuorumAckTracker::new(1, 2, 2);
    assert_eq!(tracker.next_offset(), 3);
    assert_eq!(tracker.next_offset(), 4);
    tracker.rewind_next_offset(4);
    assert_eq!(tracker.peek_next_offset(), 4);
    tracker.rewind_next_offset(1);
    assert_eq!(tracker.peek_next_offset(), 3);
    // Past the offsets taken: nothing to give back
    tracker.rewind_next_offset(5);
    assert_eq!(tracker.peek_next_offset(), 3);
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

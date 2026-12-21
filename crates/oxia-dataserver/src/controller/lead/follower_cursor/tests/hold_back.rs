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

//! The tests of the commit offset that the cursor holds back, as the failpoint
//! makes it.

use std::rc::Rc;
use std::time::Duration;

use oxia_failpoint::{self as failpoint, Hold};

use super::fixtures::*;
use crate::controller::lead::follower_cursor::follower_cursor::HOLD_BACK_COMMIT_ADVERTISEMENT;
use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;

#[test]
fn test_follower_cursor_holds_back_the_commit_advertisement() {
    simulate(async |mut env| {
        let hold_back = HoldBack::enable();
        env.append_entries(2).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let mut regular = tracker.new_cursor_acker(0).unwrap();

        let fc = env.cursor(&tracker, 0, true);
        assert_eq!(env.next_append().await.entry.offset, 1);

        tracker.advance_head_offset(1);
        regular.ack(1);
        // At the head, with a commit offset to advertise, and held back
        hold_back.0.reached(1).await;
        assert_eq!(env.provider.appends("f1").len(), 1);
        hold_back.0.release();
        let req = env.next_append().await;
        assert!(req.entry.as_option().is_none());
        assert_eq!(req.commit_offset, 1);
        fc.close().await;
    });
}

#[test]
fn test_follower_cursor_sends_the_held_back_commit_offset_with_a_new_entry() {
    simulate(async |mut env| {
        let hold_back = HoldBack::enable();
        env.append_entries(2).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let mut regular = tracker.new_cursor_acker(0).unwrap();

        let fc = env.cursor(&tracker, 0, true);
        assert_eq!(env.next_append().await.entry.offset, 1);

        tracker.advance_head_offset(1);
        regular.ack(1);
        hold_back.0.reached(1).await;
        env.append_entries(3).await;
        tracker.advance_head_offset(2);
        let req = env.next_append().await;
        assert_eq!(req.entry.offset, 2);
        assert_eq!(req.commit_offset, 1);

        // Held back again, with no new entry to end the wait
        regular.ack(2);
        assert_eq!(tracker.commit_offset(), 2);
        hold_back.0.reached(2).await;
        assert_eq!(env.provider.appends("f1").len(), 2);
        env.runtime
            .timeout(Duration::from_secs(10), fc.close())
            .await
            .expect("the cursor didn't close");
    });
}

#[test]
fn test_follower_cursor_ends_when_the_tracker_closes_while_holding_back() {
    simulate(async |mut env| {
        let hold_back = HoldBack::enable();
        env.append_entries(2).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let mut regular = tracker.new_cursor_acker(0).unwrap();

        let fc = env.cursor(&tracker, 0, true);
        assert_eq!(env.next_append().await.entry.offset, 1);
        tracker.advance_head_offset(1);
        regular.ack(1);
        hold_back.0.reached(1).await;

        tracker.close();
        env.eventually(|| env.provider.open.get() == 0).await;
        assert_eq!(env.provider.appends("f1").len(), 1);
        assert_eq!(env.provider.streams.borrow().len(), 1);
        fc.close().await;
    });
}

/// Holds back the advertisement of the commit offset while it lives, until its
/// hold is released.
struct HoldBack(Hold);

impl HoldBack {
    fn enable() -> Self {
        let hold = Hold::new();
        failpoint::enable(HOLD_BACK_COMMIT_ADVERTISEMENT, hold.clone());
        HoldBack(hold)
    }
}

impl Drop for HoldBack {
    fn drop(&mut self) {
        failpoint::disable(HOLD_BACK_COMMIT_ADVERTISEMENT);
    }
}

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

//! The tests of the commit offset that the cursor holds back, as compio-sim's
//! failpoint makes it: simulated only, as a test forces a failpoint in a
//! simulation.

use std::rc::Rc;
use std::time::Duration;

use super::fixtures::*;
use crate::controller::lead::follower_cursor::follower_cursor::HOLD_BACK_COMMIT_ADVERTISEMENT;
use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_follower_cursor_holds_back_the_commit_advertisement() {
    let delay = Duration::from_millis(500);
    simulate(async |mut env| {
        let _hold_back = HoldBack::enable(delay);
        env.append_entries(2).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let mut regular = tracker.new_cursor_acker(0).unwrap();

        let fc = env.cursor(&tracker, 0, true);
        assert_eq!(env.next_append().await.entry.offset, 1);

        let advanced = env.runtime.now();
        tracker.advance_head_offset(1);
        regular.ack(1);
        let req = env.next_append().await;
        assert!(req.entry.as_option().is_none());
        assert_eq!(req.commit_offset, 1);
        assert!(env.runtime.now() - advanced >= delay);
        fc.close().await;
    });
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_follower_cursor_sends_the_held_back_commit_offset_with_a_new_entry() {
    simulate(async |mut env| {
        let _hold_back = HoldBack::enable(Duration::from_secs(3600));
        env.append_entries(2).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let mut regular = tracker.new_cursor_acker(0).unwrap();

        let fc = env.cursor(&tracker, 0, true);
        assert_eq!(env.next_append().await.entry.offset, 1);

        tracker.advance_head_offset(1);
        regular.ack(1);
        env.append_entries(3).await;
        tracker.advance_head_offset(2);
        let req = env.next_append().await;
        assert_eq!(req.entry.offset, 2);
        assert_eq!(req.commit_offset, 1);

        regular.ack(2);
        assert_eq!(tracker.commit_offset(), 2);
        env.no_append().await;
        env.runtime
            .timeout(Duration::from_secs(10), fc.close())
            .await
            .expect("the cursor didn't close");
    });
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_follower_cursor_ends_when_the_tracker_closes_while_holding_back() {
    simulate(async |mut env| {
        let _hold_back = HoldBack::enable(Duration::from_secs(3600));
        env.append_entries(2).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let mut regular = tracker.new_cursor_acker(0).unwrap();

        let fc = env.cursor(&tracker, 0, true);
        assert_eq!(env.next_append().await.entry.offset, 1);
        tracker.advance_head_offset(1);
        regular.ack(1);
        env.runtime.sleep(Duration::from_millis(100)).await;

        tracker.close();
        env.eventually(|| env.provider.open.get() == 0).await;
        env.no_append().await;
        assert_eq!(env.provider.streams.borrow().len(), 1);
        fc.close().await;
    });
}

/// Holds back the advertisement of the commit offset for `delay` while it lives:
/// a simulated test only, as compio-sim forces its failpoints.
pub(super) struct HoldBack;

impl HoldBack {
    pub(super) fn enable(delay: Duration) -> Self {
        compio_sim::buggify::force_value(HOLD_BACK_COMMIT_ADVERTISEMENT, delay);
        compio_sim::buggify::force(HOLD_BACK_COMMIT_ADVERTISEMENT);
        HoldBack
    }
}

impl Drop for HoldBack {
    fn drop(&mut self) {
        compio_sim::buggify::disable(HOLD_BACK_COMMIT_ADVERTISEMENT);
    }
}

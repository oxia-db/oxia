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

use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;
use crate::wal::INVALID_OFFSET;
use oxia_common::metric::KeyValue;
use oxia_common::metric::Unit;
use oxia_common::rpc::grpc::Code;
use oxia_common::rpc::grpc::Status;
use std::cell::Cell;
use std::rc::Rc;

use std::time::Duration;

use oxia_common::metric::new_sync_gauge;

use super::fixtures::*;
use crate::db::kvstore::tests::metric;

#[test]
fn test_follower_cursor_retries_when_the_commit_advertisement_fails() {
    simulate(async |mut env| {
        env.append_entries(2).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let mut regular = tracker.new_cursor_acker(0).unwrap();
        let fail_advertisement = Rc::new(Cell::new(true));
        *env.provider.send.borrow_mut() = Box::new({
            let fail_advertisement = Rc::clone(&fail_advertisement);
            move |req| {
                if req.entry.as_option().is_none() && fail_advertisement.replace(false) {
                    return Err(Status::new(Code::Unknown, "injected"));
                }
                Ok(())
            }
        });

        let fc = env.cursor(&tracker, 0, true);
        assert_eq!(env.next_append().await.entry.offset, 1);

        tracker.advance_head_offset(1);
        regular.ack(1);
        let req = env.next_append().await;
        assert_eq!(req.entry.offset, 1);
        assert_eq!(req.commit_offset, 1);
        assert!(!fail_advertisement.get());
        assert_eq!(env.provider.streams.borrow().len(), 2);
        fc.close().await;
    });
}

#[test]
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

#[test]
fn test_follower_cursor_advertising_sends_the_entry_that_woke_it() {
    simulate(async |mut env| {
        env.append_entries(1).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let fc = env.cursor(&tracker, 0, true);
        env.eventually(|| env.provider.streams.borrow().len() == 1)
            .await;
        env.runtime.sleep(Duration::from_millis(100)).await;

        env.append_entries(2).await;
        tracker.advance_head_offset(1);
        let mut req = env.next_append().await;
        while req.entry.offset != 1 {
            req = env.next_append().await;
        }
        assert_eq!(req.commit_offset, 0);
        fc.close().await;
    });
}

/// Not in the Go tests.
#[test]
fn test_follower_cursor_reports_its_ack_offset() {
    simulate(async |mut env| {
        env.append_entries(1).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, INVALID_OFFSET));
        let labels = [KeyValue::new("follower", "ack-offset-gauge")];
        let gauge = || {
            metric(
                "test_follower_cursor_ack_offset_count",
                &["follower=\"ack-offset-gauge\""],
            )
        };

        let fc = env.cursor(&tracker, INVALID_OFFSET, false);
        fc.report_ack_offset(new_sync_gauge(
            "test_follower_cursor_ack_offset_count",
            "",
            Unit::NONE,
            &labels,
        ));
        assert_eq!(gauge(), Some(INVALID_OFFSET as f64));
        env.next_append().await;
        env.ack(0);
        env.eventually(|| fc.ack_offset() == 0).await;
        assert_eq!(gauge(), Some(0.0));
        fc.close().await;
        assert_eq!(gauge(), None);
    });
}

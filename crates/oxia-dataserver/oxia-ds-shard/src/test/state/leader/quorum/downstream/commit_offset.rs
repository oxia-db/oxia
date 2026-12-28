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

use oxia_ds_db::INVALID_OFFSET;
use oxia_error::Code;
use oxia_error::Status;
use std::cell::Cell;
use std::rc::Rc;

use std::time::Duration;

use super::fixtures::*;

#[compio::test]
async fn test_follower_cursor_retries_when_the_commit_advertisement_fails() {
    simulate(async |mut env| {
        env.append_entries(2).await;
        let votes = env.votes(3, 0, 0);
        let regular = votes.voter(0);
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

        let fc = env.follower(&votes, 0, true);
        assert_eq!(env.next_append().await.entry.offset, 1);

        votes.lead(1);
        regular.ack(1);
        let req = env.next_append().await;
        assert_eq!(req.entry.offset, 1);
        assert_eq!(req.commit_offset, 1);
        assert!(!fail_advertisement.get());
        assert_eq!(env.provider.streams.borrow().len(), 2);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_cursor_advertising_sends_the_entry_that_woke_it() {
    simulate(async |mut env| {
        env.append_entries(1).await;
        let votes = env.votes(3, 0, 0);
        let fc = env.follower(&votes, 0, true);
        env.eventually(|| env.provider.streams.borrow().len() == 1)
            .await;
        oxia_rt::sleep(Duration::from_millis(100)).await;

        env.append_entries(2).await;
        votes.lead(1);
        let mut req = env.next_append().await;
        while req.entry.offset != 1 {
            req = env.next_append().await;
        }
        assert_eq!(req.commit_offset, 0);
        fc.close().await;
    })
    .await;
}

/// The gauge of a member goes with it. Not in the Go tests.
#[compio::test]
async fn test_follower_cursor_reports_its_ack_offset() {
    simulate(async |mut env| {
        env.append_entries(1).await;
        let votes = env.votes(3, 0, INVALID_OFFSET);
        let fc = env.follower(&votes, INVALID_OFFSET, false);
        assert_eq!(fc.ack_offset(), INVALID_OFFSET);
        env.next_append().await;
        env.ack(0);
        env.eventually(|| fc.ack_offset() == 0).await;
        assert!(!fc.close_and_look().await, "the gauge stays");
    })
    .await;
}

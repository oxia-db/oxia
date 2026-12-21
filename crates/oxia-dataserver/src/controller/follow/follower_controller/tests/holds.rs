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

//! The races of the follower that the failpoints hold in one order, which a
//! schedule reaches only at times.

use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;
use oxia_failpoint::{self as failpoint, Hold};
use oxia_proto::replication::ServingStatus;

use super::super::error::FollowerError;
use super::super::{HOLD_APPLY_AFTER_READ, HOLD_SNAPSHOT_RESPONSE};
use super::fixtures::*;

/// Holds the code at the failpoint `name` while it lives, until its hold is
/// released.
struct Holding(&'static str, Hold);

impl Holding {
    fn new(name: &'static str) -> Self {
        let hold = Hold::new();
        failpoint::enable(name, hold.clone());
        Holding(name, hold)
    }
}

impl Drop for Holding {
    fn drop(&mut self) {
        failpoint::disable(self.0);
        self.1.release();
    }
}

/// A leader that goes away once the follower installed its snapshot, before
/// the follower answers: the install fails to answer, and the follower, which
/// installed the snapshot, isn't following.
#[test]
fn test_follower_controller_install_snapshot_fails_when_the_leader_is_gone() {
    dst_test(|runtime| async move {
        let env = Env::sim(runtime.clone());
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = env.snapshot_chunks(1).await;
        let (caller, end) = env.open_stream(SEND_SNAPSHOT, 1);
        let holding = Holding::new(HOLD_SNAPSHOT_RESPONSE);
        let handler = {
            let fc = Rc::clone(&fc);
            env.runtime
                .spawn(async move { fc.install_snapshot(end).await })
        };
        for chunk in chunks {
            caller.credit().await;
            caller.send(Bytes::from(chunk.encode_to_vec()));
        }
        caller.credit().await;
        caller.half_close();
        // Installed, and the answer held
        holding.1.reached(1).await;
        assert_eq!(fc.commit_offset(), 99);
        drop(caller);
        drop(holding);
        let result = handler.await;
        assert!(
            matches!(
                &result,
                Err(FollowerError::Unavailable { context, .. }) if context == "failed to send snapshot response"
            ),
            "{result:?}"
        );
        assert_eq!(fc.commit_offset(), 99);
        assert_ne!(fc.status(), ServingStatus::FOLLOWER);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_install_snapshot_while_applying_entries() {
    install_snapshot_while_applying_entries(99);
}

#[test]
fn test_follower_install_snapshot_below_applied_entries() {
    install_snapshot_while_applying_entries(4);
}

/// A snapshot up to `last` that the follower installs while its applier holds
/// a committed entry that it read before: the applier discards it, and the
/// follower goes on from the snapshot.
fn install_snapshot_while_applying_entries(last: i64) {
    dst_test(move |runtime| async move {
        let logs = capture_logs();
        let discarded = || {
            logs.lines("Discarded the committed entries read before the snapshot install")
                .len()
        };
        for restarted in [true, false] {
            let env = Env::sim(runtime.clone());
            let mut fc = env.replicating_follower().await;
            env.append_uncommitted_entries(&fc, 20).await;
            if restarted {
                fc.close().await.unwrap();
                fc = env.open().await;
                truncate(&fc, 1, 1, 19).await.unwrap();
            }
            let chunks = env.snapshot_chunks_up_to(1, last).await;
            let stream = env.append_entries(&fc, 1);
            let holding = Holding::new(HOLD_APPLY_AFTER_READ);
            stream
                .add_request(add_request(1, 20, &[("b", "20")], 19))
                .await;
            assert_eq!(stream.get_response().await, 20);
            assert!(matches!(
                stream.cancel().await,
                Err(FollowerError::Canceled)
            ));
            // The applier read an entry and holds it, while the snapshot installs
            holding.1.reached(1).await;
            env.install_snapshot(&fc, &chunks).await.unwrap();
            let before = discarded();
            drop(holding);
            env.eventually(|| discarded() > before).await;
            assert_eq!(fc.commit_offset(), last);
            let db_commit_offset = fc.db().unwrap().read_commit_offset().await;
            assert_eq!(db_commit_offset.unwrap(), last);
            assert_eq!(read_value(&fc, "a").await, None);
            assert_eq!(read_value(&fc, "b").await, None);
            let key = format!("key-{last}");
            let value = format!("value-{last}");
            assert_eq!(read_value(&fc, &key).await, Some(value));

            // The entry after the snapshot waits for its commit offset
            let stream = env.append_entries(&fc, 1);
            let mut append = add_request(1, last + 1, &[("b", "next")], last);
            append.cumulative_acks_supported = true;
            stream.add_request(append).await;
            assert_eq!(stream.get_response().await, last + 1);
            assert_eq!(fc.commit_offset(), last);
            stream.add_request(advertisement(last + 1)).await;
            env.eventually(|| fc.commit_offset() == last + 1).await;
            assert_eq!(read_value(&fc, "b").await.as_deref(), Some("next"));
            fc.close().await.unwrap();
            stream.join().await.unwrap_err();
        }
        assert_eq!(discarded(), 2);
    });
}

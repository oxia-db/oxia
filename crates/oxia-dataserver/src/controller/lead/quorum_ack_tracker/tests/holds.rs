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

//! The close of a leader while the apply of a committed entry is in flight,
//! which a failpoint holds.

use std::cell::Cell;
use std::rc::Rc;

use oxia_failpoint::{self as failpoint, Hold};

use super::fixtures::cold_leader;
use crate::controller::lead::leader_controller::HOLD_APPLY;
use crate::controller::lead::leader_controller::tests::simulate as leader_simulate;
use oxia_db::tests::{get, get_value, put, puts};

/// A leader that closes while it applies a committed write waits for the
/// apply, whose write then succeeds and stays in the database.
#[test]
fn test_quorum_ack_tracker_close_waits_for_in_flight_callback() {
    leader_simulate(async |env| {
        let lc = cold_leader(&env).await;
        let hold = Hold::new();
        failpoint::enable(HOLD_APPLY, hold.clone());
        let written = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move { lc.write(puts(vec![put("k", "1")])).await }
        });
        // The write is committed, and its apply held
        hold.reached(1).await;
        failpoint::disable(HOLD_APPLY);
        let closed = Rc::new(Cell::new(false));
        let closing = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            let closed = Rc::clone(&closed);
            async move {
                lc.close().await.unwrap();
                closed.set(true);
            }
        });
        // The store is in memory: whatever the close does but wait for the
        // apply ends within these turns
        for _ in 0..1000 {
            yield_now().await;
        }
        assert!(!closed.get());
        hold.release();
        closing.await;
        let written = written.await;
        assert!(written.is_ok(), "{written:?}");
        let db = env.open_db().await;
        let stored = get(&db, &get_value("k")).await.unwrap().value;
        db.close().await.unwrap();
        assert_eq!(stored.as_deref(), Some(&b"1"[..]));
    });
}

async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return std::task::Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    })
    .await;
}

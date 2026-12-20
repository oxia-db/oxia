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
//! which compio-sim's failpoint holds: simulated only, as a test forces a
//! failpoint in a simulation.

use std::rc::Rc;
use std::time::Duration;

use super::fixtures::cold_leader;
use crate::controller::lead::leader_controller::HOLD_APPLY;
use crate::controller::lead::leader_controller::tests::simulate as leader_simulate;
use crate::db::tests::{get, get_value, put, puts};

/// A leader that closes while it applies a committed write waits for the
/// apply, whose write then succeeds and stays in the database.
#[test]
fn test_quorum_ack_tracker_close_waits_for_in_flight_callback() {
    leader_simulate(async |env| {
        let lc = cold_leader(&env).await;
        compio_sim::buggify::force_value(HOLD_APPLY, Duration::from_secs(1));
        compio_sim::buggify::force(HOLD_APPLY);
        let written = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move { lc.write(puts(vec![put("k", "1")])).await }
        });
        // The write is committed, and its apply held
        env.runtime.sleep(Duration::from_millis(500)).await;
        let closing = env.runtime.now();
        lc.close().await.unwrap();
        assert!(env.runtime.now() - closing >= Duration::from_millis(400));
        compio_sim::buggify::disable(HOLD_APPLY);
        let written = written.await;
        assert!(written.is_ok(), "{written:?}");
        let db = env.open_db().await;
        let stored = get(&db, &get_value("k")).await.unwrap().value;
        db.close().await.unwrap();
        assert_eq!(stored.as_deref(), Some(&b"1"[..]));
    });
}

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

use std::time::Instant;

use super::*;
use crate::join;

const LIMIT: Duration = Duration::from_secs(60);

/// The first step that the test looks for waits until the test lets go: no other step does, of this coordinator or of
/// another one.
#[test]
fn test_hold_stops_a_coordinator_at_a_step() {
    crate::test("test_hold_stops_a_coordinator_at_a_step", || async {
        let record = Record::new(2);
        let status = ClusterStatus::default();
        let hold = Hold::new(&record, 0, |step| matches!(step, Step::Stored(_)));
        // The same step of another one goes on, before and after the one that is held
        record.step(1, Step::Stored(&status)).await;
        let held = async {
            record.step(0, Step::Store(&status)).await;
            record.step(0, Step::Stored(&status)).await;
            Instant::now()
        };
        let let_go = async {
            assert_eq!(hold.reached(LIMIT).await, Ok(()));
            record.step(0, Step::Stored(&status)).await;
            record.step(1, Step::Stored(&status)).await;
            oxia_rt::sleep(LIMIT).await;
            let let_go = Instant::now();
            drop(hold);
            let_go
        };
        let (held, let_go) = join(held, let_go).await;
        assert!(held >= let_go);
        assert_eq!(record.lock().statuses.len(), 4);
    });
}

#[test]
fn test_hold_reports_a_step_that_does_not_come() {
    crate::test("test_hold_reports_a_step_that_does_not_come", || async {
        let record = Record::new(1);
        let hold = Hold::new(&record, 0, |step| matches!(step, Step::Store(_)));
        record
            .step(0, Step::Stored(&ClusterStatus::default()))
            .await;
        let failure = "the coordinator doesn't get to the step within 60s";
        assert_eq!(hold.reached(LIMIT).await, Err(failure.to_owned()));
        assert_eq!(format!("{hold:?}"), "Hold { id: 1, .. }");
    });
}

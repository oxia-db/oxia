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

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use super::*;

#[test]
fn test_scenario_runs_its_body_in_a_simulation() {
    let ran = AtomicBool::new(false);
    scenario("test_scenario_runs_its_body_in_a_simulation", |runtime| {
        let ran = &ran;
        async move {
            // An hour passes at once in virtual time
            runtime.sleep(Duration::from_secs(3600)).await;
            ran.store(compio_sim::is_simulation(), Ordering::Relaxed);
            Vec::new()
        }
    });
    assert!(ran.load(Ordering::Relaxed));
}

#[test]
#[should_panic(expected = "2 check(s) failed:\n- \"k\": the put is lost\n- follower 1 is behind")]
fn test_scenario_fails_with_the_failures_of_its_body() {
    scenario(
        "test_scenario_fails_with_the_failures_of_its_body",
        |_| async {
            vec![
                "\"k\": the put is lost".to_owned(),
                "follower 1 is behind".to_owned(),
            ]
        },
    );
}

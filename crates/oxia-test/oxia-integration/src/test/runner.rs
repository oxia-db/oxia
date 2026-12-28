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

use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use super::*;

#[test]
fn test_scenario_runs_its_body_in_a_simulation() {
    let ran = AtomicBool::new(false);
    scenario("test_scenario_runs_its_body_in_a_simulation", || {
        let ran = &ran;
        async move {
            // An hour passes at once in virtual time
            oxia_rt::sleep(Duration::from_secs(3600)).await;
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
        || async {
            vec![
                "\"k\": the put is lost".to_owned(),
                "follower 1 is behind".to_owned(),
            ]
        },
    );
}

/// With `OXIA_SIM_LOG`, the logs of a seed go to stderr, from the info level up, each with its virtual time: seen from
/// the outside, as the test runs its body in a process of its own that has the variable.
#[test]
fn test_logs_go_to_stderr_once_asked_for() {
    const NAME: &str = "test_logs_go_to_stderr_once_asked_for";
    let variable = format!("{ENV_PREFIX}_LOG");
    if std::env::var_os(&variable).is_some() {
        test(NAME, || async {
            oxia_rt::sleep(Duration::from_secs(90)).await;
            tracing::info!("an event");
            tracing::debug!("a detail");
        });
        return;
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args([&format!("runner::tests::{NAME}"), "--exact", "--nocapture"])
        .env(&variable, "1")
        .output()
        .unwrap();
    let logs = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{logs}");
    let event = logs.lines().find(|line| line.contains("an event")).unwrap();
    assert!(event.trim_start().starts_with("90.0"), "{event}");
    assert!(!logs.contains("a detail"), "{logs}");
}

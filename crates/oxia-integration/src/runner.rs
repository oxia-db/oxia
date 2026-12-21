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

use oxia_rt::Runtime;

#[cfg(test)]
#[path = "test/runner.rs"]
mod tests;

/// The calls of the real machine that a server makes as it starts, which a
/// simulated test of a cluster lets it make ([`oxia_rt::dst::test_allowing`]):
/// the validation of its options stats its directories, as Go's does, through
/// std, which compio-sim doesn't simulate.
pub const REAL_CALLS: &[&str] = &["stat"];

/// Runs the simulated test `body` of a cluster, as
/// [`oxia_rt::dst::test_allowing`] with [`REAL_CALLS`], once the state
/// that the process keeps for all its runs has started: the meter of Oxia's
/// metrics, which the first run of a seed would otherwise start, and which the
/// check of its replay would not (compio-sim#19); and the process-wide
/// subscriber that the clusters collect their servers' logs through, so that
/// every simulated test of the process logs to the same one.
pub fn test<F, Fut>(body: F)
where
    F: Fn(Runtime) -> Fut + Sync,
    Fut: Future<Output = ()>,
{
    let _ = oxia_metrics::meter();
    crate::logs::install();
    oxia_rt::dst::test_allowing(REAL_CALLS, body);
}

/// Runs the scenario `body`, a black-box test of a cluster, as [`test()`] does:
/// once per seed of the environment, each in a simulation of its own. The body
/// returns what its checks found wrong, one failure per item, and nothing when
/// the cluster kept its contract.
///
/// # Panics
///
/// With the failures that the body of a seed returns, once compio-sim has
/// printed the seed and the command that replays it; or with the panic of the
/// body.
pub fn scenario<F, Fut>(body: F)
where
    F: Fn(Runtime) -> Fut + Sync,
    Fut: Future<Output = Vec<String>>,
{
    test(|runtime| {
        let checked = body(runtime);
        async move {
            let failures = checked.await;
            assert!(failures.is_empty(), "{}", report(&failures));
        }
    });
}

/// The failures of a scenario, one per line.
fn report(failures: &[String]) -> String {
    let mut report = format!("{} check(s) failed:", failures.len());
    for failure in failures {
        report.push_str("\n- ");
        report.push_str(failure);
    }
    report
}

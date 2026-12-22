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

use std::time::Duration;

use compio_sim::runner::{Config, Test};
use compio_sim::{Builder, Escapes, Sim};
use oxia_rt::Runtime;

#[cfg(test)]
#[path = "test/runner.rs"]
mod tests;

/// The prefix of the variables that choose the seeds, which compio-sim reads
/// (`Config::from_env_with_prefix`): `OXIA_SIM_SEED` runs one seed;
/// otherwise `OXIA_SIM_SEEDS` seeds run (4 by default) from
/// `OXIA_SIM_FIRST_SEED` (0 by default); `OXIA_SIM_CHECK_DETERMINISM=1` runs
/// each seed twice, and `OXIA_SIM_CHECK_DETERMINISM_SEEDS=<n>` limits that to
/// the first `n`.
pub const ENV_PREFIX: &str = "OXIA_SIM";

/// The calls of the real machine that a server makes as it starts, which a
/// simulated test lets it make: the validation of its options stats its
/// directories, as Go's does, through std, which compio-sim doesn't simulate.
/// Any other call that goes around the simulation fails the seed.
pub const REAL_CALLS: &[&str] = &["stat"];

const TIME_LIMIT: Duration = Duration::from_secs(24 * 3600);

/// Runs the simulated test `name`, whose body is `body`, once per seed of the
/// environment ([`ENV_PREFIX`]), on compio-sim, in virtual time from
/// [`oxia_rt::start_date`], allowing the calls [`REAL_CALLS`]. A seed that
/// fails prints the command that replays it, `just sim-replay <seed> <name>`,
/// so `name` is the name of the test function.
///
/// The state that the process keeps for all its runs starts first, outside any
/// seed, as the check of a seed's replay would not start it again
/// (compio-sim#19): the meter of Oxia's metrics, and the clock of quanta,
/// which the latency histograms read and which calibrates itself by spinning
/// on the clock, which in a seed moves virtual time.
///
/// # Panics
///
/// With the panic of `body` or of a task that it spawned, once the seed that
/// failed and its replay command are printed.
pub fn test<F, Fut>(name: &str, body: F)
where
    F: Fn(Runtime) -> Fut + Sync,
    Fut: Future<Output = ()>,
{
    let _ = oxia_metrics::meter();
    drop(quanta::Clock::new());
    Config::from_env_with_prefix(ENV_PREFIX)
        .replay_hint(|seed, name| format!("replay with `just sim-replay {seed} {name}`"))
        .run_test(name, &Scenario(body));
}

/// Runs the scenario `name` as [`test`] does, whose body returns the checks
/// that failed: a seed fails when any did, with all of them.
///
/// # Panics
///
/// As [`test`], and with the failed checks.
pub fn scenario<F, Fut>(name: &str, body: F)
where
    F: Fn(Runtime) -> Fut + Sync,
    Fut: Future<Output = Vec<String>>,
{
    test(name, |runtime| {
        let checked = body(runtime);
        async move {
            let failures = checked.await;
            assert!(failures.is_empty(), "{}", report(&failures));
        }
    });
}

fn report(failures: &[String]) -> String {
    let mut report = format!("{} check(s) failed:", failures.len());
    for failure in failures {
        report.push_str("\n- ");
        report.push_str(failure);
    }
    report
}

struct Scenario<F>(F);

impl<F, Fut> Test for Scenario<F>
where
    F: Fn(Runtime) -> Fut,
    Fut: Future<Output = ()>,
{
    fn configure(&self, builder: &mut Builder) {
        let escapes = REAL_CALLS
            .iter()
            .fold(Escapes::fail(), |escapes, call| escapes.allow(call));
        builder
            .time_limit(TIME_LIMIT)
            .wall_clock(oxia_rt::start_date())
            .escapes(escapes);
    }

    fn run(&self, sim: &mut Sim) -> Result<(), compio_sim::Error> {
        sim.block_on(async { (self.0)(Runtime::compio()).await })
    }
}

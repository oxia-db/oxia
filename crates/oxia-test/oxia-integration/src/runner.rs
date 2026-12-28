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
/// simulated test lets it make: the validation of its configuration stats its
/// directories, as Go's does, through std, which compio-sim doesn't simulate.
/// Any other call that goes around the simulation fails the seed.
pub const REAL_CALLS: &[&str] = &["stat"];

const TIME_LIMIT: Duration = Duration::from_secs(24 * 3600);

/// Runs the simulated test `name`, whose body is `body`, once per seed of the
/// environment ([`ENV_PREFIX`]), on compio-sim, in virtual time, allowing the
/// calls [`REAL_CALLS`]. A seed that fails prints the command that replays it,
/// `just sim-replay <seed> <name>`, so `name` is the name of the test function.
///
/// The logs of a seed are written to nowhere, at the trace level, so that the
/// fields of every log of the servers are evaluated, as in a server that logs
/// them. A test that sets a subscriber of its own in its body gets its logs.
/// With `OXIA_SIM_LOG=1`, those from the info level up go to stderr, with the
/// virtual time of each.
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
    F: Fn() -> Fut + Sync,
    Fut: Future<Output = ()>,
{
    run(name, config(), body);
}

/// Runs the scenario `name` as [`test()`] does, whose body returns the checks
/// that failed: a seed fails when any did, with all of them.
///
/// # Panics
///
/// As [`test()`], and with the failed checks.
pub fn scenario<F, Fut>(name: &str, body: F)
where
    F: Fn() -> Fut + Sync,
    Fut: Future<Output = Vec<String>>,
{
    run_checked(name, config(), body);
}

/// Runs the scenario `name` as [`scenario`] does, on fewer seeds: the count of
/// the environment divided by [`COSTLY_SHARE`], at least one, from the same
/// first seed. For a scenario whose seeds take long, e.g. one that writes a
/// segment of the WAL to have it trimmed, so that the runs of the pull
/// requests, of main and of the nightly jobs stay within their time.
///
/// # Panics
///
/// As [`scenario`].
pub fn costly_scenario<F, Fut>(name: &str, body: F)
where
    F: Fn() -> Fut + Sync,
    Fut: Future<Output = Vec<String>>,
{
    let var = |suffix: &str| std::env::var(format!("{ENV_PREFIX}_{suffix}")).ok();
    let number = |suffix: &str| var(suffix).and_then(|value| value.trim().parse::<u64>().ok());
    let first = number("SEED").or_else(|| number("FIRST_SEED")).unwrap_or(0);
    let seeds = var("SEED").map_or_else(|| number("SEEDS").unwrap_or(DEFAULT_SEEDS), |_| 1);
    let seeds = (seeds / COSTLY_SHARE).max(1);
    run_checked(name, config().seeds(first..first + seeds), body);
}

/// What a [`costly_scenario`] divides the count of seeds of the environment by.
pub const COSTLY_SHARE: u64 = 8;

const DEFAULT_SEEDS: u64 = 4;

fn config() -> Config {
    Config::from_env_with_prefix(ENV_PREFIX)
        .replay_hint(|seed, name| format!("replay with `just sim-replay {seed} {name}`"))
}

fn run<F, Fut>(name: &str, config: Config, body: F)
where
    F: Fn() -> Fut + Sync,
    Fut: Future<Output = ()>,
{
    let _ = oxia_metrics::meter();
    drop(quanta::Clock::new());
    config.run_test(name, &Scenario(body));
}

fn run_checked<F, Fut>(name: &str, config: Config, body: F)
where
    F: Fn() -> Fut + Sync,
    Fut: Future<Output = Vec<String>>,
{
    run(name, config, || {
        // On the heap: a debug build copies it from frame to frame on its way to the
        // simulation, and a long scenario then takes the whole stack of its thread
        let checked = Box::pin(body());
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
    F: Fn() -> Fut,
    Fut: Future<Output = ()>,
{
    fn configure(&self, builder: &mut Builder) {
        let escapes = REAL_CALLS
            .iter()
            .fold(Escapes::fail(), |escapes, call| escapes.allow(call));
        builder.time_limit(TIME_LIMIT).escapes(escapes);
    }

    fn run(&self, sim: &mut Sim) -> Result<(), compio_sim::Error> {
        sim.block_on(async {
            let is_logged = || std::env::var(format!("{ENV_PREFIX}_LOG")).is_ok();
            let _logs = if compio_sim::outside_simulation(is_logged) {
                tracing::subscriber::set_default(
                    tracing_subscriber::fmt()
                        .with_timer(tracing_subscriber::fmt::time::uptime())
                        .with_max_level(tracing::Level::INFO)
                        .with_ansi(false)
                        .with_writer(std::io::stderr)
                        .finish(),
                )
            } else {
                tracing::subscriber::set_default(
                    tracing_subscriber::fmt()
                        .without_time()
                        .with_max_level(tracing::Level::TRACE)
                        .with_writer(std::io::sink)
                        .finish(),
                )
            };
            (self.0)().await;
        })
    }
}

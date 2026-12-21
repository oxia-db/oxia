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

//! Deterministic simulation testing on compio-sim (docs/rust/5-testing.md).
//!
//! A test whose body runs through [`test()`] runs once on compio in a normal
//! build, and, built with `RUSTFLAGS="--cfg compio_sim"`, once per seed on
//! [compio-sim](https://docs.rs/compio-sim), which simulates compio itself: a
//! seeded scheduler, virtual time, and simulated machines, disks and networks.
//! The body is the same in both builds, and takes the [`Runtime`] of its core.
//!
//! The seeds come from the environment, as `just sim-test`, `sim-shard` and
//! `sim-replay` set it:
//!
//! - `OXIA_SIM_SEED=<n>` runs seed `n` alone;
//! - otherwise `OXIA_SIM_SEEDS` seeds run (4 by default), from
//!   `OXIA_SIM_FIRST_SEED` (0 by default);
//! - `OXIA_SIM_CHECK_DETERMINISM=1` runs each seed twice, and fails at the first
//!   event where the two runs differ; with it,
//!   `OXIA_SIM_CHECK_DETERMINISM_SEEDS=<n>` runs only the first `n` seeds
//!   twice, and the others once, as the CI of a pull request does.
//!
//! compio-sim reads them, through its `Config::from_env_with_prefix`, which
//! also reads `OXIA_SIM_JOBS` and `OXIA_SIM_COVERAGE`. It reads
//! `OXIA_SIM_CHECK_DETERMINISM_SEEDS` from 0.4.0 on
//! (mattisonchao/compio-sim#26); until then, `sweeps` splits the seeds. A failing seed is printed
//! with the command that replays it, `just sim-replay <seed> <test>`.

use std::future::Future;
#[cfg(compio_sim)]
use std::ops::Range;

use crate::runtime::Runtime;

/// The prefix of the variables that choose the seeds: `OXIA_SIM_SEED`,
/// `OXIA_SIM_SEEDS`, `OXIA_SIM_FIRST_SEED`, `OXIA_SIM_CHECK_DETERMINISM`, ...
pub const ENV_PREFIX: &str = "OXIA_SIM";

/// Runs the async test `body` with the runtime of its core: once on compio, or
/// under `--cfg compio_sim` once per seed on compio-sim, in virtual time.
///
/// A seed of compio-sim that still runs after an hour of virtual
/// time fails: a timer keeps it going.
///
/// # Panics
///
/// With the panic of the body or of a task that it spawned. On compio-sim, after
/// the seed that failed and the command that replays it are printed.
pub fn test<F, Fut>(body: F)
where
    F: Fn(Runtime) -> Fut + Sync,
    Fut: Future<Output = ()>,
{
    #[cfg(not(compio_sim))]
    Runtime::block_on_compio(body).expect("compio starts");
    #[cfg(compio_sim)]
    run_seeds(test_name::<F>(), &SimTest { body, allowed: &[] });
}

/// Runs the async test `body` as [`test()`] does, where compio-sim lets it make
/// the calls `allowed` of the real machine, by their names in compio-sim's
/// `escape` module, such as `stat`: the run fails at any other call that goes
/// around the simulation, as in [`test()`].
///
/// # Panics
///
/// As [`test()`].
pub fn test_allowing<F, Fut>(allowed: &'static [&'static str], body: F)
where
    F: Fn(Runtime) -> Fut + Sync,
    Fut: Future<Output = ()>,
{
    #[cfg(not(compio_sim))]
    {
        let _ = allowed;
        Runtime::block_on_compio(body).expect("compio starts");
    }
    #[cfg(compio_sim)]
    run_seeds(test_name::<F>(), &SimTest { body, allowed });
}

/// Runs `body` once and returns its output, for a test that returns what it
/// computes, or whose body can run only once: on compio in a normal build, and
/// under `--cfg compio_sim` in a simulation of the first seed that [`test()`]
/// would run.
///
/// # Panics
///
/// With the panic of `body`, or if the simulation fails.
pub fn run<F, Fut>(body: F) -> Fut::Output
where
    F: FnOnce(Runtime) -> Fut,
    Fut: Future,
{
    run_allowing(&[], body)
}

/// Runs `body` once as [`run()`] does, where compio-sim lets it make the calls
/// `allowed` of the real machine, as [`test_allowing`] does.
///
/// # Panics
///
/// As [`run()`].
pub fn run_allowing<F, Fut>(allowed: &'static [&'static str], body: F) -> Fut::Output
where
    F: FnOnce(Runtime) -> Fut,
    Fut: Future,
{
    #[cfg(not(compio_sim))]
    {
        let _ = allowed;
        Runtime::block_on_compio(body).expect("compio starts")
    }
    #[cfg(compio_sim)]
    {
        drop(quanta::Clock::new());
        let mut sim = compio_sim::Builder::new()
            .seed(first_seed())
            .time_limit(TIME_LIMIT)
            .wall_clock(crate::time::start_date())
            .escapes(escapes(allowed))
            .build()
            .expect("the simulation starts");
        sim.block_on(async { body(Runtime::compio()).await })
            .expect("the simulation runs")
    }
}

/// The name of the test whose body is the closure `F`: its type's path without
/// the crate and the closures, e.g. `time::jitter::tests::test_jitter` for
/// `oxia_common::time::jitter::tests::test_jitter::{{closure}}`.
///
/// A fixture that wraps the closure of the test is generic over it, so the
/// type of the fixture's closure holds the test's as its last closure argument:
/// `db::tests::get::test_get` for `oxia_dataserver::db::tests::simulate<(),
/// oxia_dataserver::db::tests::get::test_get::{{closure}}>::{{closure}}`.
#[cfg_attr(not(any(test, compio_sim)), expect(dead_code))]
fn test_name<F>() -> &'static str {
    closure_path(std::any::type_name::<F>())
}

/// The path of the closure type `name`, through the fixtures that wrap it.
#[cfg_attr(not(any(test, compio_sim)), expect(dead_code))]
fn closure_path(name: &str) -> &str {
    if let Some(argument) = last_closure_argument(name) {
        return closure_path(argument);
    }
    let path = name.trim_end_matches("::{{closure}}");
    path.split_once("::").map_or(path, |(_, rest)| rest)
}

/// The last generic argument of `name` that is a closure, if any.
#[cfg_attr(not(any(test, compio_sim)), expect(dead_code))]
fn last_closure_argument(name: &str) -> Option<&str> {
    let (open, close) = (name.find('<')?, name.rfind('>')?);
    let mut depth = 0_usize;
    let mut start = open + 1;
    let mut closure = None;
    for (i, c) in name
        .char_indices()
        .take_while(|&(i, _)| i <= close)
        .skip(start)
    {
        match c {
            '<' | '(' | '[' => depth += 1,
            '>' | ')' | ']' if depth > 0 => depth -= 1,
            ',' | '>' if depth == 0 => {
                let argument = name[start..i].trim();
                if argument.ends_with("{{closure}}") {
                    closure = Some(argument);
                }
                start = i + 1;
            }
            _ => {}
        }
    }
    closure
}

/// A seed of compio-sim still running after this much virtual time fails:
/// something keeps a timer going (a retry, a lease) and the test never ends.
#[cfg(compio_sim)]
const TIME_LIMIT: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

/// Runs `test` once per seed of the environment, printing the command that
/// replays a seed that fails.
#[cfg(compio_sim)]
fn run_seeds<T: compio_sim::runner::Test + Sync>(name: &str, test: &T) {
    // quanta, which the latency histograms of nanometer read, calibrates its
    // clock once per process by spinning on it. In a simulation the spin moves
    // virtual time, so the first run of a seed would not replay: calibrate
    // it first, on the real clock
    drop(quanta::Clock::new());
    // TODO(compio-sim#26): compio-sim 0.4.0 reads
    // OXIA_SIM_CHECK_DETERMINISM_SEEDS itself; drop `sweeps` then
    let config = compio_sim::runner::Config::from_env_with_prefix(ENV_PREFIX)
        .replay_hint(|seed, name| format!("replay with `just sim-replay {seed} {name}`"));
    for (seeds, check) in sweeps(|name| std::env::var(name).ok()) {
        if !seeds.is_empty() {
            config
                .clone()
                .seeds(seeds)
                .check_determinism(check)
                .run_test(name, test);
        }
    }
}

/// The seeds that the variables that `var` reads ask for, as compio-sim reads
/// them, in two sweeps: the seeds that run twice to check that they replay,
/// then those that run once. Either may be empty.
///
/// # Panics
///
/// If a variable holds something else than a number.
#[cfg(compio_sim)]
fn sweeps(var: impl Fn(&str) -> Option<String>) -> [(Range<u64>, bool); 2] {
    let number = |suffix: &str| {
        let name = format!("{ENV_PREFIX}_{suffix}");
        var(&name).map(|value| {
            value
                .trim()
                .parse::<u64>()
                .unwrap_or_else(|_| panic!("{name}={value} is not a number"))
        })
    };
    let first = seed_of(&var);
    let count = match var(&format!("{ENV_PREFIX}_SEED")) {
        Some(_) => 1,
        None => number("SEEDS").unwrap_or(DEFAULT_SEEDS),
    };
    let check = var(&format!("{ENV_PREFIX}_CHECK_DETERMINISM"))
        .is_some_and(|value| !matches!(value.trim(), "" | "0" | "false"));
    let checked = if check {
        number("CHECK_DETERMINISM_SEEDS").map_or(count, |seeds| seeds.min(count))
    } else {
        0
    };
    let (split, end) = (first.saturating_add(checked), first.saturating_add(count));
    [(first..split, true), (split..end, false)]
}

/// The seeds that compio-sim runs when `OXIA_SIM_SEEDS` is unset.
#[cfg(compio_sim)]
const DEFAULT_SEEDS: u64 = 4;

/// The first seed that [`test()`] would run: `OXIA_SIM_SEED`, else
/// `OXIA_SIM_FIRST_SEED`, else 0.
///
/// # Panics
///
/// If the variable holds something else than a number.
#[cfg(compio_sim)]
fn first_seed() -> u64 {
    seed_of(|name| std::env::var(name).ok())
}

/// The first seed that the variables that `var` reads ask for, as
/// [`first_seed`].
///
/// # Panics
///
/// If the variable holds something else than a number.
#[cfg(compio_sim)]
fn seed_of(var: impl Fn(&str) -> Option<String>) -> u64 {
    ["SEED", "FIRST_SEED"]
        .into_iter()
        .map(|name| format!("{ENV_PREFIX}_{name}"))
        .find_map(|name| var(&name).map(|value| (name, value)))
        .map_or(0, |(name, value)| {
            value
                .parse()
                .unwrap_or_else(|_| panic!("{name}={value} is not a number"))
        })
}

/// What compio-sim does at a call of the real machine: fails the run, unless
/// the call is one of `allowed`.
#[cfg(compio_sim)]
fn escapes(allowed: &[&'static str]) -> compio_sim::Escapes {
    allowed
        .iter()
        .fold(compio_sim::Escapes::fail(), |escapes, call| {
            escapes.allow(call)
        })
}

/// A test body on compio-sim.
#[cfg(compio_sim)]
struct SimTest<F> {
    body: F,
    /// The calls of the real machine that the body may make.
    allowed: &'static [&'static str],
}

#[cfg(compio_sim)]
impl<F, Fut> compio_sim::runner::Test for SimTest<F>
where
    F: Fn(Runtime) -> Fut,
    Fut: Future<Output = ()>,
{
    fn configure(&self, builder: &mut compio_sim::Builder) {
        // std's clock reads the date that the runtimes give
        builder
            .time_limit(TIME_LIMIT)
            .wall_clock(crate::time::start_date())
            .escapes(escapes(self.allowed));
    }

    fn run(&self, sim: &mut compio_sim::Sim) -> Result<(), compio_sim::Error> {
        sim.block_on(async { (self.body)(Runtime::compio()).await })
    }
}

#[cfg(test)]
mod tests;

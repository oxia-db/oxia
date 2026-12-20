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
//!   event where the two runs differ.
//!
//! compio-sim's own names (`COMPIO_SIM_SEED`, ...) are read where Oxia's are
//! unset, so the replay command that compio-sim prints works too. A failing seed
//! is printed with the command that replays it.

use std::future::Future;

use crate::runtime::Runtime;

/// The variable of the one seed to run.
pub const SEED_ENV: &str = "OXIA_SIM_SEED";
/// The variable of the number of seeds to run.
pub const SEEDS_ENV: &str = "OXIA_SIM_SEEDS";
/// The variable of the first seed to run.
pub const FIRST_SEED_ENV: &str = "OXIA_SIM_FIRST_SEED";
/// The variable that runs each seed twice and compares the runs.
pub const CHECK_DETERMINISM_ENV: &str = "OXIA_SIM_CHECK_DETERMINISM";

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
        let mut sim = compio_sim::Builder::new()
            .seed(seeds().start)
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
const TIME_LIMIT: std::time::Duration = std::time::Duration::from_secs(3600);

/// Runs `test` once per seed of the environment, printing the command that
/// replays a seed that fails.
#[cfg(compio_sim)]
fn run_seeds<T: compio_sim::runner::Test + Sync>(name: &str, test: &T) {
    use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

    let check_determinism = env_flag(
        CHECK_DETERMINISM_ENV,
        compio_sim::runner::CHECK_DETERMINISM_ENV,
    );
    for seed in seeds() {
        let config = compio_sim::runner::Config::default()
            .seeds(seed..seed.saturating_add(1))
            .check_determinism(check_determinism);
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| config.run_test(name, test))) {
            eprintln!(
                "oxia: `{name}` failed with seed {seed}; replay with `just sim-replay {seed} {name}`"
            );
            resume_unwind(panic);
        }
    }
}

/// The seeds that the environment asks for.
#[cfg(compio_sim)]
fn seeds() -> std::ops::Range<u64> {
    use compio_sim::runner::{FIRST_SEED_ENV as FIRST, SEED_ENV as ONE, SEEDS_ENV as COUNT};

    if let Some(seed) = env_u64(SEED_ENV, ONE) {
        return seed..seed.saturating_add(1);
    }
    let first = env_u64(FIRST_SEED_ENV, FIRST).unwrap_or(0);
    first..first.saturating_add(env_u64(SEEDS_ENV, COUNT).unwrap_or(4))
}

/// The number in the variable `oxia`, else in `compio`, if either is set.
///
/// # Panics
///
/// If the variable holds something else than a number.
#[cfg(compio_sim)]
fn env_u64(oxia: &str, compio: &str) -> Option<u64> {
    let (name, value) = env(oxia, compio)?;
    Some(
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name}={value} is not a number")),
    )
}

/// Whether the variable `oxia`, else `compio`, is set to something else than
/// empty or `0`.
#[cfg(compio_sim)]
fn env_flag(oxia: &str, compio: &str) -> bool {
    env(oxia, compio).is_some_and(|(_, value)| !value.is_empty() && value != "0")
}

#[cfg(compio_sim)]
fn env<'a>(oxia: &'a str, compio: &'a str) -> Option<(&'a str, String)> {
    [oxia, compio]
        .into_iter()
        .find_map(|name| std::env::var(name).ok().map(|value| (name, value)))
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

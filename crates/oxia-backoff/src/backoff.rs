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

//! The backoffs, built with [backon]: that of the retries, from `backoff.go`,
//! Go's `NewBackOff`, an exponential backoff that never stops, and that of the
//! accepts that fail, grpc-go's.

use std::time::Duration;

use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder};
use oxia_rt::Runtime;

/// The first interval of [`new_back_off`], as Go's `DefaultInitialInterval`.
pub const DEFAULT_INITIAL_INTERVAL: Duration = Duration::from_millis(100);

/// The first interval for retrying a remote server that is likely down, as
/// Go's `SlowInitialInterval`.
pub const SLOW_INITIAL_INTERVAL: Duration = Duration::from_secs(10);

const MULTIPLIER: f32 = 1.5;
const MAX_INTERVAL: Duration = Duration::from_secs(60);
const ACCEPT_FIRST_DELAY: Duration = Duration::from_millis(5);
const ACCEPT_MAX_DELAY: Duration = Duration::from_secs(1);

/// The waits before each retry, from [`DEFAULT_INITIAL_INTERVAL`], as Go's
/// `NewBackOff`. See [`new_back_off_with_initial_interval`].
#[must_use]
pub fn new_back_off(runtime: &Runtime) -> ExponentialBackoff {
    new_back_off_with_initial_interval(runtime, DEFAULT_INITIAL_INTERVAL)
}

/// The waits before each retry, from `initial_interval`, as Go's
/// `NewBackOffWithInitialInterval`: each interval is 1.5 times the one
/// before, up to a minute, and the waits never end. Each wait adds a random
/// part of up to its interval, where Go's randomizes it within half of it on
/// either side, from a seed that the core's runtime draws: a simulation
/// replays the same waits. A retry loop that starts over builds a new one, as
/// Go's `Reset`.
#[must_use]
pub fn new_back_off_with_initial_interval(
    runtime: &Runtime,
    initial_interval: Duration,
) -> ExponentialBackoff {
    ExponentialBuilder::new()
        .with_min_delay(initial_interval)
        .with_factor(MULTIPLIER)
        .with_max_delay(MAX_INTERVAL)
        .without_max_times()
        .with_jitter()
        .with_jitter_seed(runtime.random_u64())
        .build()
}

/// The delays after the accepts of a server that fail in a row, as grpc-go's
/// `Serve` waits: 5 ms after the first, twice as long after each one that
/// follows, up to a second, without jitter, and never ending. An accept that succeeds starts a new one.
#[must_use]
pub fn new_accept_back_off() -> ExponentialBackoff {
    ExponentialBuilder::new()
        .with_min_delay(ACCEPT_FIRST_DELAY)
        .with_factor(2.0)
        .with_max_delay(ACCEPT_MAX_DELAY)
        .without_max_times()
        // Unused without jitter: given, backon doesn't draw a seed from
        // fastrand's generator of the thread, which a simulation replays
        .with_jitter_seed(0)
        .build()
}

#[cfg(test)]
#[path = "test/backoff.rs"]
mod tests;

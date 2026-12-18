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

//! The backoff of the retries, from `backoff.go`: Go's `NewBackOff`, an
//! exponential backoff of the `cenkalti/backoff` library, which never stops.

use std::time::Duration;

use oxia_runtime::Runtime;

/// The first interval of [`BackOff::new`], as Go's `DefaultInitialInterval`.
pub const DEFAULT_INITIAL_INTERVAL: Duration = Duration::from_millis(100);

/// The first interval for retrying a remote server that is likely down, as
/// Go's `SlowInitialInterval`.
pub const SLOW_INITIAL_INTERVAL: Duration = Duration::from_secs(10);

const RANDOMIZATION_FACTOR: f64 = 0.5;
const MULTIPLIER: f64 = 1.5;
const MAX_INTERVAL: Duration = Duration::from_secs(60);

/// An exponential backoff that never stops, as Go's `NewBackOff` makes: each
/// interval is 1.5 times the one before, up to a minute, and each wait is
/// randomized within half of its interval on either side, from the random
/// numbers of the core's runtime.
#[derive(Debug)]
pub struct BackOff {
    runtime: Runtime,
    initial_interval: Duration,
    current_interval: Duration,
}

impl BackOff {
    /// A backoff from [`DEFAULT_INITIAL_INTERVAL`], as Go's `NewBackOff`.
    pub fn new(runtime: Runtime) -> Self {
        Self::with_initial_interval(runtime, DEFAULT_INITIAL_INTERVAL)
    }

    /// A backoff from `initial_interval`, as Go's
    /// `NewBackOffWithInitialInterval`.
    pub fn with_initial_interval(runtime: Runtime, initial_interval: Duration) -> Self {
        BackOff {
            runtime,
            initial_interval,
            current_interval: initial_interval,
        }
    }

    /// The wait before the next retry, as Go's `NextBackOff`: the current
    /// interval, randomized, which then grows.
    pub fn next_back_off(&mut self) -> Duration {
        let current = self.current_interval.as_secs_f64();
        let delta = RANDOMIZATION_FACTOR * current;
        let (min, max) = (current - delta, current + delta);
        let random = (self.runtime.random_u64() >> 11) as f64 / (1u64 << 53) as f64;
        let next = Duration::from_secs_f64(min + random * (max - min));
        self.current_interval = if current >= MAX_INTERVAL.as_secs_f64() / MULTIPLIER {
            MAX_INTERVAL
        } else {
            self.current_interval.mul_f64(MULTIPLIER)
        };
        next
    }

    /// Starts over from the initial interval, as Go's `Reset`: the retries
    /// made progress.
    pub fn reset(&mut self) {
        self.current_interval = self.initial_interval;
    }
}

#[cfg(test)]
mod tests;

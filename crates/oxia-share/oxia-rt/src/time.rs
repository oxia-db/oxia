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

use std::ops::{Add, Sub};
use std::sync::LazyLock;
use std::time::Duration;

/// A point in time, as a [`Runtime`](crate::Runtime) counts it: in production, from
/// when the process first read the clock; in a simulation, from the start of the
/// run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Instant(Duration);

/// Production's instants count from here, so that those of different cores
/// compare.
static EPOCH: LazyLock<std::time::Instant> = LazyLock::new(std::time::Instant::now);

impl Instant {
    /// The instant of production that `instant` of std is. In a simulation of
    /// compio-sim's, the instant of the run that it is, by its distance from
    /// now.
    #[must_use]
    pub fn from_std(instant: std::time::Instant) -> Self {
        #[cfg(compio_sim)]
        if let Some(now) = Self::simulated_now() {
            let std_now = std::time::Instant::now();
            return match instant.checked_duration_since(std_now) {
                Some(ahead) => now + ahead,
                None => Instant(now.0.saturating_sub(std_now - instant)),
            };
        }
        Instant(instant.saturating_duration_since(*EPOCH))
    }

    /// The time of compio-sim's run on this thread, from its start, if one runs
    /// here: a simulation's instants count from its start, whatever the clock
    /// of std reads.
    #[cfg(compio_sim)]
    pub(crate) fn simulated_now() -> Option<Self> {
        compio_sim::is_simulation().then(|| Instant(compio_sim::time::elapsed()))
    }

    #[cfg(not(compio_sim))]
    pub(crate) fn to_std(self) -> std::time::Instant {
        *EPOCH + self.0
    }
}

impl Add<Duration> for Instant {
    type Output = Instant;

    fn add(self, duration: Duration) -> Instant {
        Instant(self.0 + duration)
    }
}

/// The time since an earlier instant, or zero if it is later.
impl Sub for Instant {
    type Output = Duration;

    fn sub(self, earlier: Instant) -> Duration {
        self.0.saturating_sub(earlier.0)
    }
}

/// What [`Runtime::timeout`](crate::Runtime::timeout) returns when its future
/// doesn't finish in time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("deadline elapsed")]
pub struct Elapsed;

/// The wall-clock date that a simulation starts at, 2026-01-01: its
/// [`Runtime::system_time`](crate::Runtime::system_time) is this date plus the
/// simulated time, as std's clock reads it there.
#[cfg_attr(not(compio_sim), expect(dead_code))]
#[must_use]
pub fn start_date() -> std::time::SystemTime {
    std::time::UNIX_EPOCH + Duration::from_secs(1_767_225_600)
}

#[cfg(test)]
#[path = "test/time.rs"]
mod tests;

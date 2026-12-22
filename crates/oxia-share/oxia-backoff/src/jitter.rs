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

//! The jitter of the periodic tasks, from `jitter.go`.

use std::time::Duration;

use oxia_rt::Runtime;

/// A duration drawn uniformly from `[interval - max_deviation, interval +
/// max_deviation)` with the random numbers of `runtime`, as Go's `Jitter`:
/// `interval` itself if `max_deviation` is zero. The draw has a precision of
/// a nanosecond, and saturates at zero and at the largest duration.
#[must_use]
pub fn jitter(runtime: &Runtime, interval: Duration, max_deviation: Duration) -> Duration {
    if max_deviation.is_zero() {
        return interval;
    }
    let span = u64::try_from(max_deviation.as_nanos().saturating_mul(2)).unwrap_or(u64::MAX);
    interval
        .saturating_add(Duration::from_nanos(runtime.random_below(span)))
        .saturating_sub(max_deviation)
}

#[cfg(test)]
#[path = "test/jitter.rs"]
mod tests;

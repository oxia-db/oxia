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

//! When a data server is probed, and when it counts as unavailable.

use std::time::Duration;

use oxia_backoff::backoff::new_back_off_with_initial_interval;

#[cfg(test)]
#[path = "../test/dataserver/policy.rs"]
mod tests;

/// How long the waits before the retries grow, on average, as Go's.
const MAX_RETRY_INTERVAL: Duration = Duration::from_secs(60);

/// How the health of a data server is checked, as Go's `health.CheckPolicy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthCheckPolicy {
    /// From the start of a probe to the next one, and from a check of the drain to the next one.
    pub interval: Duration,
    /// How long the data server has to answer a probe, or a handshake.
    pub timeout: Duration,
    /// How many probes in a row fail before the data server is unavailable.
    pub failure_threshold: u32,
    /// The first wait, on average, before a data server that is unavailable is probed again, and before a
    /// watch that broke is opened again. The next ones grow up to a minute.
    pub retry_interval: Duration,
}

impl Default for HealthCheckPolicy {
    fn default() -> Self {
        HealthCheckPolicy {
            interval: Duration::from_secs(2),
            timeout: Duration::from_secs(5),
            failure_threshold: 3,
            retry_interval: Duration::from_secs(10),
        }
    }
}

impl HealthCheckPolicy {
    /// The waits before each retry, which never end. A data server that is back waits for them, so they are
    /// as long as Go's on average: Go takes an interval, give or take a half, where the backoff adds up to
    /// the whole of it.
    pub(super) fn retry_waits(&self) -> impl Iterator<Item = Duration> + use<> {
        let waits = new_back_off_with_initial_interval(self.retry_interval * 2 / 3);
        waits.map(|wait| wait.min(MAX_RETRY_INTERVAL))
    }
}

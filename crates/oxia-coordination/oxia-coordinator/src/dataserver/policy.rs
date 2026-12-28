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

/// How the health of a data server is checked, as Go's `health.CheckPolicy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthCheckPolicy {
    /// From the start of a probe to the next one, and from a check of the drain to the next one.
    pub interval: Duration,
    /// How long the data server has to answer a probe, or a handshake.
    pub timeout: Duration,
    /// How many probes in a row fail before the data server is unavailable.
    pub failure_threshold: u32,
    /// The first wait before a data server that is unavailable is probed again, and before its watch is
    /// opened again. The next ones are longer.
    pub retry_interval: Duration,
}

impl Default for HealthCheckPolicy {
    fn default() -> Self {
        HealthCheckPolicy {
            interval: Duration::from_secs(2),
            timeout: Duration::from_secs(5),
            failure_threshold: 3,
            // From 5 s to 10 s with its random part, where Go's `SlowInitialInterval` gives 5 s to 15 s
            retry_interval: Duration::from_secs(5),
        }
    }
}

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

//! The periods and the limits of the scheduler, with their defaults.

use std::time::Duration;

use crate::io::oxia::proto::v1::{AutoSplitConfig, LoadBalancer};

#[cfg(test)]
#[path = "../test/metadata_ext/periods.rs"]
mod tests;

const DEFAULT_SCHEDULE_INTERVAL: Duration = Duration::from_secs(30);
const DEFAULT_QUARANTINE_TIME: Duration = Duration::from_secs(5 * 60);
const DEFAULT_MAX_SHARD_SIZE_MB: u32 = 1024;
const DEFAULT_MAX_THROUGHPUT_OPS: u32 = 10_000;
const DEFAULT_STABILIZATION_PERIOD: Duration = Duration::from_secs(60);
const DEFAULT_COOLDOWN_PERIOD: Duration = Duration::from_secs(5 * 60);
const DEFAULT_COLLECTION_INTERVAL: Duration = Duration::from_secs(30);
const DEFAULT_MAX_SHARDS_PER_NAMESPACE: u32 = 64;

impl LoadBalancer {
    /// The time between two rounds, as Go's `GetScheduleIntervalDurationOrDefault`: never zero.
    #[must_use]
    pub fn schedule_interval_or_default(&self) -> Duration {
        interval_or(&self.schedule_interval, DEFAULT_SCHEDULE_INTERVAL)
    }

    /// How long the leader of a shard stays where it is after a transfer failed, as Go's
    /// `GetQuarantineTimeDurationOrDefault`: never zero.
    #[must_use]
    pub fn quarantine_time_or_default(&self) -> Duration {
        interval_or(&self.quarantine_time, DEFAULT_QUARANTINE_TIME)
    }
}

impl AutoSplitConfig {
    /// The size from which a shard is split.
    #[must_use]
    pub fn max_shard_size_mb_or_default(&self) -> u32 {
        limit_or(self.max_shard_size_mb, DEFAULT_MAX_SHARD_SIZE_MB)
    }

    /// The operations per second from which a shard is split.
    #[must_use]
    pub fn max_throughput_ops_or_default(&self) -> u32 {
        limit_or(self.max_throughput_ops, DEFAULT_MAX_THROUGHPUT_OPS)
    }

    /// How many shards the splits make in a namespace at most.
    #[must_use]
    pub fn max_shards_per_namespace_or_default(&self) -> u32 {
        limit_or(
            self.max_shards_per_namespace,
            DEFAULT_MAX_SHARDS_PER_NAMESPACE,
        )
    }

    /// How long a shard is over a limit before it is split, which can be zero, as the policy of Go's
    /// scheduler has it.
    #[must_use]
    pub fn stabilization_period_or_default(&self) -> Duration {
        parse(&self.stabilization_period).unwrap_or(DEFAULT_STABILIZATION_PERIOD)
    }

    /// The time between two splits in a namespace, which can be zero, as the policy of Go's scheduler has
    /// it.
    #[must_use]
    pub fn cooldown_period_or_default(&self) -> Duration {
        parse(&self.cooldown_period).unwrap_or(DEFAULT_COOLDOWN_PERIOD)
    }

    /// The time between two collections of the sizes and the operations of the shards, as Go's
    /// `GetCollectionIntervalDurationOrDefault`: never zero.
    #[must_use]
    pub fn collection_interval_or_default(&self) -> Duration {
        interval_or(&self.collection_interval, DEFAULT_COLLECTION_INTERVAL)
    }
}

/// None if it isn't set, or isn't a duration, which the checks of the configuration refuse. A negative one is
/// zero.
fn parse(duration: &str) -> Option<Duration> {
    let duration = duration.parse::<oxia_yaml::Duration>();
    duration.ok().map(oxia_yaml::Duration::to_duration)
}

fn interval_or(interval: &str, default: Duration) -> Duration {
    let interval = parse(interval).filter(|interval| !interval.is_zero());
    interval.unwrap_or(default)
}

fn limit_or(limit: u32, default: u32) -> u32 {
    if limit == 0 { default } else { limit }
}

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

use super::*;

/// A duration of a configuration, and what it stands for.
type Case = (&'static str, Duration);

#[test]
fn test_load_balancer_schedule_interval_duration() {
    let cases: [Case; 4] = [
        ("", DEFAULT_SCHEDULE_INTERVAL),
        ("2s", Duration::from_secs(2)),
        ("x", DEFAULT_SCHEDULE_INTERVAL),
        ("0s", DEFAULT_SCHEDULE_INTERVAL),
    ];
    for (schedule_interval, or_default) in cases {
        let load_balancer = LoadBalancer {
            schedule_interval: schedule_interval.to_owned(),
            ..Default::default()
        };
        assert_eq!(load_balancer.schedule_interval_or_default(), or_default);
    }
}

#[test]
fn test_load_balancer_quarantine_time_duration() {
    let cases: [Case; 4] = [
        ("", Duration::from_secs(300)),
        ("2m", Duration::from_secs(120)),
        ("x", Duration::from_secs(300)),
        ("0s", Duration::from_secs(300)),
    ];
    for (quarantine_time, or_default) in cases {
        let load_balancer = LoadBalancer {
            quarantine_time: quarantine_time.to_owned(),
            ..Default::default()
        };
        assert_eq!(load_balancer.quarantine_time_or_default(), or_default);
    }
}

/// Go's TestAutoSplitConfig_StabilizationPeriod, and its `_Default`.
#[test]
fn test_auto_split_config_stabilization_period() {
    let cases: [Case; 4] = [
        ("", Duration::from_secs(60)),
        ("2m", Duration::from_secs(120)),
        ("1minute", Duration::from_secs(60)),
        // As Go's NewSplitPolicy
        ("0s", Duration::ZERO),
    ];
    for (stabilization_period, or_default) in cases {
        let config = AutoSplitConfig {
            stabilization_period: stabilization_period.to_owned(),
            ..Default::default()
        };
        assert_eq!(config.stabilization_period_or_default(), or_default);
    }
}

/// Go's TestAutoSplitConfig_CooldownPeriod, and its `_Default`.
#[test]
fn test_auto_split_config_cooldown_period() {
    let cases: [Case; 4] = [
        ("", Duration::from_secs(300)),
        ("10m", Duration::from_secs(600)),
        ("5min", Duration::from_secs(300)),
        ("0s", Duration::ZERO),
    ];
    for (cooldown_period, or_default) in cases {
        let config = AutoSplitConfig {
            cooldown_period: cooldown_period.to_owned(),
            ..Default::default()
        };
        assert_eq!(config.cooldown_period_or_default(), or_default);
    }
}

/// Go's TestAutoSplitConfig_CollectionInterval, and its `_Default`.
#[test]
fn test_auto_split_config_collection_interval() {
    let cases: [Case; 5] = [
        ("", Duration::from_secs(30)),
        ("500ms", Duration::from_millis(500)),
        ("bad", Duration::from_secs(30)),
        ("-1s", Duration::from_secs(30)),
        ("0s", Duration::from_secs(30)),
    ];
    for (collection_interval, or_default) in cases {
        let config = AutoSplitConfig {
            collection_interval: collection_interval.to_owned(),
            ..Default::default()
        };
        assert_eq!(config.collection_interval_or_default(), or_default);
    }
}

#[test]
fn test_auto_split_config_max_shard_size_mb_or_default() {
    let mut config = AutoSplitConfig::default();
    assert_eq!(config.max_shard_size_mb_or_default(), 1024);
    config.max_shard_size_mb = 512;
    assert_eq!(config.max_shard_size_mb_or_default(), 512);
}

#[test]
fn test_auto_split_config_max_throughput_ops_or_default() {
    let mut config = AutoSplitConfig::default();
    assert_eq!(config.max_throughput_ops_or_default(), 10_000);
    config.max_throughput_ops = 5000;
    assert_eq!(config.max_throughput_ops_or_default(), 5000);
}

#[test]
fn test_auto_split_config_max_shards_per_namespace_or_default() {
    let mut config = AutoSplitConfig::default();
    assert_eq!(config.max_shards_per_namespace_or_default(), 64);
    config.max_shards_per_namespace = 128;
    assert_eq!(config.max_shards_per_namespace_or_default(), 128);
}

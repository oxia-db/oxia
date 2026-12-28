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

use crate::io::oxia::proto::v1::{AutoSplitConfig, Coordinator, DataServerIdentity, LoadBalancer};

use super::*;

/// A valid configuration, of one data server and one namespace.
fn base() -> ClusterConfiguration {
    ClusterConfiguration {
        namespaces: vec![namespace()],
        servers: vec![DataServerIdentity {
            internal: "server-0".to_owned(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn namespace() -> Namespace {
    Namespace {
        name: "ns".to_owned(),
        replication_factor: 1,
        initial_shard_count: 1,
        ..Default::default()
    }
}

fn check(config: &ClusterConfiguration, expected: Option<&str>) {
    let error = config.validate().err().map(|error| error.to_string());
    match expected {
        Some(expected) => {
            let error = error.unwrap_or_else(|| panic!("no error, but {expected}"));
            assert!(error.starts_with("cluster configuration: "), "{error}");
            assert!(error.contains(expected), "{error}, but {expected}");
        }
        None => assert_eq!(error, None),
    }
}

#[test]
fn test_validate_allows_empty_config() {
    check(&ClusterConfiguration::default(), None);
}

#[test]
fn test_cluster_configuration_validate_namespaces() {
    check(&base(), None);
    for (namespace, expected) in [
        (
            Namespace {
                name: "a/b".to_owned(),
                ..namespace()
            },
            "invalid path separator",
        ),
        (
            Namespace {
                replication_factor: 0,
                ..namespace()
            },
            r#"namespace "ns" has invalid replicationFactor=0"#,
        ),
        (
            Namespace {
                initial_shard_count: 0,
                ..namespace()
            },
            r#"namespace "ns" has invalid initialShardCount=0"#,
        ),
        (
            Namespace {
                key_sorting: "x".to_owned(),
                ..namespace()
            },
            r#"namespace "ns" has invalid keySorting"#,
        ),
        (
            Namespace {
                anti_affinities: vec![AntiAffinity {
                    mode: "strict".to_owned(),
                    ..Default::default()
                }],
                ..namespace()
            },
            r#"namespace "ns" has invalid antiAffinities[0]: labels must not be empty"#,
        ),
        (
            Namespace {
                replication_factor: 2,
                ..namespace()
            },
            "replicationFactor=2 but only 1 servers are configured",
        ),
    ] {
        let config = ClusterConfiguration {
            namespaces: vec![namespace],
            ..base()
        };
        check(&config, Some(expected));
    }
}

#[test]
fn test_cluster_configuration_validate_load_balancer_durations() {
    for (schedule_interval, quarantine_time, expected) in [
        ("x", "", Some("invalid loadBalancer.scheduleInterval")),
        ("", "x", Some("invalid loadBalancer.quarantineTime")),
        ("1s", "1m", None),
    ] {
        let load_balancer = LoadBalancer {
            schedule_interval: schedule_interval.to_owned(),
            quarantine_time: quarantine_time.to_owned(),
            ..Default::default()
        };
        let config = ClusterConfiguration {
            load_balancer: load_balancer.into(),
            ..base()
        };
        check(&config, expected);
    }
}

#[test]
fn test_cluster_configuration_validate_auto_split_durations() {
    for (stabilization_period, cooldown_period, collection_interval, expected) in [
        ("1m", "5m", "", None),
        ("", "", "", None),
        ("1minute", "", "", Some("stabilizationPeriod")),
        ("", "5min", "", Some("cooldownPeriod")),
        ("", "", "200", Some("invalid autoSplit.collectionInterval")),
        (
            "",
            "",
            "-1s",
            Some("collectionInterval must not be negative"),
        ),
    ] {
        let auto_split = AutoSplitConfig {
            enabled: true,
            stabilization_period: stabilization_period.to_owned(),
            cooldown_period: cooldown_period.to_owned(),
            collection_interval: collection_interval.to_owned(),
            ..Default::default()
        };
        let config = ClusterConfiguration {
            auto_split: auto_split.into(),
            ..base()
        };
        check(&config, expected);
    }
}

#[test]
fn test_cluster_configuration_validate_coordinators() {
    let address = "coordinator-0.example.com:6651";
    for (coordinators, expected) in [
        (vec![("coordinator-0", address)], None),
        (
            vec![("", address)],
            Some("coordinator name must not be empty"),
        ),
        (
            vec![("coordinator-0", address), ("coordinator-0", address)],
            Some(r#"duplicate coordinator "coordinator-0""#),
        ),
        (
            vec![("coordinator-0", " ")],
            Some(r#"coordinator "coordinator-0" publicAddress must not be empty"#),
        ),
    ] {
        let coordinators = coordinators.into_iter();
        let config = ClusterConfiguration {
            coordinators: coordinators
                .map(|(name, public_address)| Coordinator {
                    name: name.to_owned(),
                    public_address: public_address.to_owned(),
                    ..Default::default()
                })
                .collect(),
            ..base()
        };
        check(&config, expected);
    }
}

#[test]
fn test_anti_affinity_validate() {
    for (labels, mode, expected) in [
        (vec![], "strict", Err("labels must not be empty")),
        (
            vec!["zone", " "],
            "strict",
            Err("labels must not contain empty values"),
        ),
        (
            vec!["zone"],
            "",
            Err(r#"mode must be one of "strict" or "relaxed""#),
        ),
        (vec!["zone"], "relaxed", Ok(())),
        (vec!["zone"], "STRICT", Ok(())),
    ] {
        let anti_affinity = AntiAffinity {
            labels: labels.into_iter().map(str::to_owned).collect(),
            mode: mode.to_owned(),
            ..Default::default()
        };
        assert_eq!(check_anti_affinity(&anti_affinity), expected);
    }
}

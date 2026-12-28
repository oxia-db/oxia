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

//! The checks of a configuration, before it is stored or used.

use std::collections::HashSet;

use oxia_ds_key::validation::validate_namespace;
use oxia_yaml::Duration;

use crate::io::oxia::proto::v1::{AntiAffinity, ClusterConfiguration, Namespace};

#[cfg(test)]
#[path = "../test/metadata_ext/validate.rs"]
mod tests;

/// Why a configuration can't be used, in Go's words.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("cluster configuration: {0}")]
pub struct ConfigurationInvalid(String);

impl ClusterConfiguration {
    /// Checks the namespaces, the durations and the coordinators, as Go's `Validate`.
    ///
    /// # Errors
    ///
    /// The first thing that is wrong.
    pub fn validate(&self) -> Result<(), ConfigurationInvalid> {
        for namespace in &self.namespaces {
            validate_namespace(&namespace.name)
                .map_err(|error| ConfigurationInvalid(error.to_string()))?;
            self.check_namespace(namespace).map_err(|reason| {
                ConfigurationInvalid(format!("namespace {:?} has {reason}", namespace.name))
            })?;
        }
        self.check_durations()
            .and_then(|()| self.check_coordinators())
            .map_err(ConfigurationInvalid)
    }

    fn check_namespace(&self, namespace: &Namespace) -> Result<(), String> {
        let replication_factor = namespace.replication_factor;
        if replication_factor < 1 {
            return Err("invalid replicationFactor=0, must be >= 1".to_owned());
        }
        if namespace.initial_shard_count < 1 {
            return Err("invalid initialShardCount=0, must be >= 1".to_owned());
        }
        if namespace.key_sorting_type().is_none() {
            return Err(
                r#"invalid keySorting: must be one of "natural" or "hierarchical""#.to_owned(),
            );
        }
        for (index, anti_affinity) in namespace.anti_affinities.iter().enumerate() {
            check_anti_affinity(anti_affinity)
                .map_err(|reason| format!("invalid antiAffinities[{index}]: {reason}"))?;
        }
        let servers = self.servers.len();
        if replication_factor as usize > servers {
            return Err(format!(
                "replicationFactor={replication_factor} but only {servers} servers are configured"
            ));
        }
        Ok(())
    }

    fn check_durations(&self) -> Result<(), String> {
        let load_balancer = &self.load_balancer;
        let auto_split = &self.auto_split;
        for (name, duration) in [
            (
                "loadBalancer.scheduleInterval",
                &load_balancer.schedule_interval,
            ),
            (
                "loadBalancer.quarantineTime",
                &load_balancer.quarantine_time,
            ),
            (
                "autoSplit.stabilizationPeriod",
                &auto_split.stabilization_period,
            ),
            ("autoSplit.cooldownPeriod", &auto_split.cooldown_period),
            (
                "autoSplit.collectionInterval",
                &auto_split.collection_interval,
            ),
        ] {
            if duration.is_empty() {
                continue;
            }
            let parsed: Duration = duration
                .parse()
                .map_err(|error| format!("invalid {name}: {error}"))?;
            if name == "autoSplit.collectionInterval" && parsed < Duration::ZERO {
                return Err(format!("{name} must not be negative: {duration:?}"));
            }
        }
        Ok(())
    }

    fn check_coordinators(&self) -> Result<(), String> {
        let mut names = HashSet::new();
        for coordinator in &self.coordinators {
            let name = &coordinator.name;
            if name.is_empty() {
                return Err("coordinator name must not be empty".to_owned());
            }
            if !names.insert(name) {
                return Err(format!("duplicate coordinator {name:?}"));
            }
            if coordinator.public_address.trim().is_empty() {
                return Err(format!(
                    "coordinator {name:?} publicAddress must not be empty"
                ));
            }
        }
        Ok(())
    }
}

fn check_anti_affinity(anti_affinity: &AntiAffinity) -> Result<(), &'static str> {
    if anti_affinity.labels.is_empty() {
        return Err("labels must not be empty");
    }
    let mut labels = anti_affinity.labels.iter();
    if labels.any(|label| label.trim().is_empty()) {
        return Err("labels must not contain empty values");
    }
    if !matches!(
        anti_affinity.mode.to_lowercase().as_str(),
        "strict" | "relaxed"
    ) {
        return Err(r#"mode must be one of "strict" or "relaxed""#);
    }
    Ok(())
}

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

//! The section `observability` of the configuration: the metrics and the logs of a coordinator.

use oxia_logging::LogOptions;
use oxia_metrics::MetricOptions;
use oxia_yaml::null_as_default;
use serde::Deserialize;

/// The metrics and the logs of a coordinator, as Go's `ObservabilityOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ObservabilityConfig {
    /// The metrics.
    #[serde(deserialize_with = "null_as_default")]
    pub metric: MetricOptions,
    /// The logs.
    #[serde(deserialize_with = "null_as_default")]
    pub log: LogOptions,
}

impl ObservabilityConfig {
    pub(super) fn merge(&mut self, other: Self) {
        let Self { metric, log } = other;
        self.metric.merge(metric);
        self.log.merge(log);
    }

    pub(super) fn fill_defaults(&mut self) {
        self.metric.fill_defaults();
        self.log.fill_defaults();
    }
}

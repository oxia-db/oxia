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

//! The section `observability` of the configuration: the metrics and the logs of a server.

use oxia_logging::LogOptions;
use oxia_metrics::MetricOptions;
use oxia_yaml::null_as_default;
use serde::Deserialize;

#[cfg(test)]
#[path = "test/observability.rs"]
mod tests;

/// The metrics and the logs of a server, as Go's `ObservabilityOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ObservabilityOptions {
    /// The metrics.
    #[serde(deserialize_with = "null_as_default")]
    pub metric: MetricOptions,
    /// The logs.
    #[serde(deserialize_with = "null_as_default")]
    pub log: LogOptions,
}

impl ObservabilityOptions {
    /// Gives the options that aren't set the values of `other`, as
    /// [`fill_unset`](oxia_yaml::fill_unset) does.
    pub fn merge(&mut self, other: Self) {
        let Self { metric, log } = other;
        self.metric.merge(metric);
        self.log.merge(log);
    }

    /// Gives the options that aren't set their default, as Go's
    /// `WithDefault`.
    pub fn fill_defaults(&mut self) {
        self.metric.fill_defaults();
        self.log.fill_defaults();
    }
}

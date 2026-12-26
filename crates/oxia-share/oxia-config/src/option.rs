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

use serde::Deserialize;

use oxia_tls::TlsOptions;
use oxia_yaml::{fill_unset, null_as_default};

#[cfg(test)]
#[path = "test/option.rs"]
mod tests;

/// The port of the metrics by default.
pub const DEFAULT_METRICS_PORT: u16 = 8080;

/// The level of the logs by default.
pub const DEFAULT_LOG_LEVEL: &str = "info";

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
    /// [`fill_unset`] does.
    pub fn merge(&mut self, other: Self) {
        let Self { metric, log } = other;
        self.metric.merge(metric);
        self.log.merge(log);
    }

    /// Gives the options that aren't set their default, as Go's
    /// `WithDefault`.
    pub fn fill_defaults(&mut self) {
        if self.metric.bind_address.is_empty() {
            self.metric.bind_address = format!("0.0.0.0:{DEFAULT_METRICS_PORT}");
        }
        if self.log.level.is_empty() {
            DEFAULT_LOG_LEVEL.clone_into(&mut self.log.level);
        }
    }
}

/// The metrics of a server, as Go's `MetricOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct MetricOptions {
    /// Whether the server serves its metrics. When it isn't set, it does.
    pub enabled: Option<bool>,
    /// The address that the metrics are served on.
    #[serde(deserialize_with = "null_as_default")]
    pub bind_address: String,
    /// The TLS of the metrics.
    #[serde(deserialize_with = "null_as_default")]
    pub tls: TlsOptions,
}

impl MetricOptions {
    fn merge(&mut self, other: Self) {
        let Self {
            enabled,
            bind_address,
            tls,
        } = other;
        fill_unset(&mut self.enabled, enabled);
        fill_unset(&mut self.bind_address, bind_address);
        self.tls.merge(tls);
    }

    /// Whether the server serves its metrics, as Go's `IsEnabled`: unless
    /// `enabled` is false.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(true)
    }
}

/// The logs of a server, as Go's `LogOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct LogOptions {
    /// The least level of what is logged, such as `info`.
    #[serde(deserialize_with = "null_as_default")]
    pub level: String,
}

impl LogOptions {
    fn merge(&mut self, other: Self) {
        let Self { level } = other;
        fill_unset(&mut self.level, level);
    }
}

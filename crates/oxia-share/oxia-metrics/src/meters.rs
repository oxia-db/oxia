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

use std::sync::LazyLock;

use opentelemetry::KeyValue;

use super::metrics::meter_provider;

/// The name of the meter of Oxia's metrics, which the exporter gives them as
/// their `otel_scope_name`.
pub(crate) const METER_NAME: &str = "oxia";

/// The meter of Oxia's metrics, as Go's `GetMeter`: on the provider of the
/// process, [`meter_provider`].
#[must_use]
pub fn meter() -> &'static nanometer::Meter {
    static METER: LazyLock<nanometer::Meter> =
        LazyLock::new(|| nanometer::Meter::new(meter_provider(), METER_NAME));
    &METER
}

/// The labels of the metrics of a shard, as Go's `LabelsForShard`.
#[must_use]
pub fn labels_for_shard(namespace: &str, shard: i64) -> [KeyValue; 2] {
    [
        KeyValue::new("shard", shard),
        KeyValue::new("oxia_namespace", namespace.to_owned()),
    ]
}

#[cfg(test)]
#[path = "test/meters.rs"]
mod tests;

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

use nanometer::{GaugeDef, ObservableGauge};
use opentelemetry::KeyValue;

use super::Unit;
use super::meters::get_meter;

/// A gauge read from a callback at each collection, as Go's `Gauge`, until it
/// is unregistered, or dropped.
#[derive(Debug)]
pub struct Gauge {
    _observed: ObservableGauge,
}

impl Gauge {
    /// Stops observing the gauge, as Go's `Unregister`: its series leaves the
    /// export.
    pub fn unregister(self) {}
}

/// A gauge named `name`, of the series of `labels`, which exports what
/// `callback` returns at each collection, as Go's `NewGauge`.
///
/// The callback runs on the thread of the collection, so it reads only what
/// any thread may. What a core owns is better given with a [`SyncGauge`] that
/// the core sets.
pub fn new_gauge(
    name: &'static str,
    description: &'static str,
    unit: Unit,
    labels: &[KeyValue],
    callback: impl Fn() -> i64 + Send + Sync + 'static,
) -> Gauge {
    Gauge {
        _observed: get_meter().observable_gauge(
            gauge_def(name, description, unit),
            labels,
            callback,
        ),
    }
}

/// A gauge that is set, as Go's `SyncGauge`. It exports nothing until the
/// first [`record`](Self::record), and its series leaves the export once its
/// last handle is dropped.
#[derive(Debug)]
pub struct SyncGauge(nanometer::Gauge);

impl SyncGauge {
    /// Sets the gauge to `value`, which the next collection exports.
    #[inline]
    pub fn record(&self, value: i64) {
        self.0.set(value);
    }
}

/// A gauge named `name`, of the series of `labels`, which is set, as Go's
/// `NewSyncGauge`.
#[must_use]
pub fn new_sync_gauge(
    name: &'static str,
    description: &'static str,
    unit: Unit,
    labels: &[KeyValue],
) -> SyncGauge {
    SyncGauge(get_meter().gauge(gauge_def(name, description, unit), labels))
}

fn gauge_def(name: &'static str, description: &'static str, unit: Unit) -> GaugeDef {
    GaugeDef::new(name).description(description).unit(unit.0)
}

#[cfg(test)]
mod tests;

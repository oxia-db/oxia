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

use nanometer::{CounterDef, LocalCounter, LocalUpDownCounter, UpDownCounterDef};
use opentelemetry::KeyValue;

use super::Unit;
use super::meters::meter;

/// A counter, as Go's `Counter`, owned by the thread that created it, which
/// alone adds to it.
#[derive(Debug)]
pub struct Counter(LocalCounter);

impl Counter {
    /// Adds one.
    #[inline]
    pub fn inc(&self) {
        self.0.add(1);
    }

    /// Adds `incr`.
    #[inline]
    pub fn add(&self, incr: u64) {
        self.0.add(incr);
    }
}

/// A counter named `name`, of the series of `labels`, as Go's `NewCounter`.
/// The counters of a series, on every thread, add up to its value, which the
/// exporter gives as a counter, with `_total` after the unit.
///
/// It takes a lock and allocates: it is created when what it measures is,
/// not for each operation.
#[must_use]
pub fn new_counter(
    name: &'static str,
    description: &'static str,
    unit: Unit,
    labels: &[KeyValue],
) -> Counter {
    let def = CounterDef::new(name).description(description).unit(unit.0);
    Counter(meter().counter(def, labels))
}

/// A counter that goes up and down, as Go's `UpDownCounter`, owned by the
/// thread that created it, which alone changes it.
#[derive(Debug)]
pub struct UpDownCounter(LocalUpDownCounter);

impl UpDownCounter {
    /// Adds one.
    #[inline]
    pub fn inc(&self) {
        self.0.add(1);
    }

    /// Adds `incr`, which may be negative.
    #[inline]
    pub fn add(&self, incr: i64) {
        self.0.add(incr);
    }

    /// Takes one away.
    #[inline]
    pub fn dec(&self) {
        self.0.add(-1);
    }

    /// Takes `diff` away.
    #[inline]
    pub fn sub(&self, diff: i64) {
        self.0.add(-diff);
    }
}

/// An up-down counter named `name`, of the series of `labels`, as Go's
/// `NewUpDownCounter`, which the exporter gives as a gauge. As
/// [`new_counter`], it takes a lock and allocates.
#[must_use]
pub fn new_up_down_counter(
    name: &'static str,
    description: &'static str,
    unit: Unit,
    labels: &[KeyValue],
) -> UpDownCounter {
    let def = UpDownCounterDef::new(name)
        .description(description)
        .unit(unit.0);
    UpDownCounter(meter().up_down_counter(def, labels))
}

#[cfg(test)]
#[path = "test/counter.rs"]
mod tests;

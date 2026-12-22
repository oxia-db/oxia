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

use std::time::Duration;

use nanometer::{HistogramDef, LatencyDef, LocalHistogram, LocalLatency, Timer};
use opentelemetry::KeyValue;

use super::Unit;
use super::meters::meter;

const SIZE_BUCKETS_BYTES: &[u64] = &[
    0x10, 0x20, 0x40, 0x80, 0x100, 0x200, 0x400, 0x800, 0x1000, 0x2000, 0x4000, 0x8000, 0x10000,
    0x20000, 0x40000, 0x80000, 0x100000, 0x200000, 0x400000, 0x800000,
];

const SIZE_BUCKETS_COUNT: &[u64] = &[
    1, 5, 10, 20, 50, 100, 200, 500, 1000, 10_000, 20_000, 50_000, 100_000, 1_000_000,
];

/// A histogram of sizes or counts, as Go's `Histogram`, owned by the thread
/// that created it, which alone records into it.
#[derive(Debug)]
pub struct Histogram(LocalHistogram);

impl Histogram {
    /// Records `value`.
    #[inline]
    pub fn record(&self, value: u64) {
        self.0.record(value);
    }
}

/// A histogram of counts named `name`, of the series of `labels`, as Go's
/// `NewCountHistogram`: its buckets go from 1 to 1,000,000.
#[must_use]
pub fn new_count_histogram(
    name: &'static str,
    description: &'static str,
    labels: &[KeyValue],
) -> Histogram {
    new_histogram(name, Unit::NONE, description, labels)
}

/// A histogram of sizes in bytes named `name`, of the series of `labels`, as
/// Go's `NewBytesHistogram`: its buckets are the powers of two from 16 bytes to
/// 8 MiB.
#[must_use]
pub fn new_bytes_histogram(
    name: &'static str,
    description: &'static str,
    labels: &[KeyValue],
) -> Histogram {
    new_histogram(name, Unit::BYTES, description, labels)
}

fn new_histogram(
    name: &'static str,
    unit: Unit,
    description: &'static str,
    labels: &[KeyValue],
) -> Histogram {
    let buckets = if unit == Unit::BYTES {
        SIZE_BUCKETS_BYTES
    } else {
        SIZE_BUCKETS_COUNT
    };
    let def = HistogramDef::new(name)
        .unit(unit.0)
        .description(description)
        .buckets(buckets);
    Histogram(meter().histogram(def, labels))
}

/// A histogram of latencies, as Go's `LatencyHistogram`, owned by the thread
/// that created it, which alone records into it. It is nanometer's (D47): its
/// timer reads the CPU's counter, and it is exported in seconds.
#[derive(Debug)]
pub struct LatencyHistogram(LocalLatency);

impl LatencyHistogram {
    /// Starts timing an operation, as Go's `Timer`. The timer records the time
    /// elapsed when it is dropped, unless it is stopped or discarded first.
    #[inline]
    #[must_use = "the timer records when it is dropped, so dropping it at once records ~0"]
    pub fn timer(&self) -> Timer<'_> {
        self.0.start()
    }

    /// Records `elapsed`, for an operation whose end a timer can't borrow the
    /// histogram until, such as an iterator that its caller drops.
    #[inline]
    pub fn record(&self, elapsed: Duration) {
        self.0.record(elapsed);
    }
}

/// A histogram of latencies named `name`, of the series of `labels`, as Go's
/// `NewLatencyHistogram`, with nanometer's buckets: Renard's R5, five per
/// decade, from 100 ns to 63 s. The first one in the process calibrates the
/// clock, which takes 10 to 200 ms, once.
#[must_use]
pub fn new_latency_histogram(
    name: &'static str,
    description: &'static str,
    labels: &[KeyValue],
) -> LatencyHistogram {
    let def = LatencyDef::new(name).description(description);
    LatencyHistogram(meter().latency(def, labels))
}

#[cfg(test)]
#[path = "test/histogram.rs"]
mod tests;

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

use nanometer::{HistogramDef, LocalHistogram};
use opentelemetry::KeyValue;
use opentelemetry_sdk::error::OTelSdkError;
use opentelemetry_sdk::metrics::MetricProducer;
use opentelemetry_sdk::metrics::data::{
    AggregatedMetrics, Histogram as HistogramData, HistogramDataPoint, Metric, MetricData,
    ScopeMetrics,
};
use oxia_runtime::{Instant, Runtime};

use super::Unit;
use super::meters::{METER_NAME, get_meter};

/// The bounds of the latencies, in microseconds: Go's, in milliseconds, from
/// 0.1 to 50,000.
const LATENCY_BUCKETS_MICROS: &[u64] = &[
    100, 200, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000, 200_000, 500_000,
    1_000_000, 2_000_000, 5_000_000, 10_000_000, 20_000_000, 50_000_000,
];

const SIZE_BUCKETS_BYTES: &[u64] = &[
    0x10, 0x20, 0x40, 0x80, 0x100, 0x200, 0x400, 0x800, 0x1000, 0x2000, 0x4000, 0x8000, 0x10000,
    0x20000, 0x40000, 0x80000, 0x100000, 0x200000, 0x400000, 0x800000,
];

const SIZE_BUCKETS_COUNT: &[u64] = &[
    1, 5, 10, 20, 50, 100, 200, 500, 1000, 10_000, 20_000, 50_000, 100_000, 1_000_000,
];

/// The microseconds of a millisecond, which a latency is recorded in and
/// exported as.
const MICROS_PER_MILLI: f64 = 1_000.0;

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
pub fn new_count_histogram(
    name: &'static str,
    description: &'static str,
    labels: &[KeyValue],
) -> Histogram {
    new_histogram(name, Unit::DIMENSIONLESS, description, labels)
}

/// A histogram of sizes in bytes named `name`, of the series of `labels`, as
/// Go's `NewBytesHistogram`: its buckets are the powers of two from 16 bytes to
/// 8 MiB.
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
    Histogram(get_meter().histogram(def, labels))
}

/// A histogram of latencies, as Go's `LatencyHistogram`, owned by the thread
/// that created it, which alone records into it. It keeps microseconds, and
/// [`HistogramProducer`] exports them in milliseconds, with Go's buckets.
#[derive(Debug)]
pub struct LatencyHistogram(LocalHistogram);

impl LatencyHistogram {
    /// Starts timing an operation on the clock of `runtime`, until
    /// [`Timer::done`].
    #[inline]
    pub fn timer<'a>(&'a self, runtime: &'a Runtime) -> Timer<'a> {
        Timer {
            histogram: self,
            runtime,
            start: runtime.now(),
        }
    }

    /// Records `elapsed`, as a [`Timer`] that ran for it does: for an operation
    /// whose end a timer can't borrow the histogram until, such as an iterator
    /// that its caller drops.
    #[inline]
    pub fn record(&self, elapsed: Duration) {
        let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        self.0.record(micros);
    }
}

/// A histogram of latencies named `name`, of the series of `labels`, as Go's
/// `NewLatencyHistogram`: its buckets go from 0.1 ms to 50 s.
pub fn new_latency_histogram(
    name: &'static str,
    description: &'static str,
    labels: &[KeyValue],
) -> LatencyHistogram {
    let def = HistogramDef::new(name)
        .unit(Unit::MILLISECONDS.0)
        .description(description)
        .buckets(LATENCY_BUCKETS_MICROS);
    LatencyHistogram(get_meter().histogram(def, labels))
}

/// The timing of an operation, as Go's `Timer`.
#[derive(Debug)]
pub struct Timer<'a> {
    histogram: &'a LatencyHistogram,
    runtime: &'a Runtime,
    start: Instant,
}

impl Timer<'_> {
    /// Records the time since the timer started, as Go's `Done`.
    #[inline]
    pub fn done(self) {
        self.histogram.record(self.runtime.now() - self.start);
    }
}

/// Exports the histograms through a reader of the SDK, as Go's
/// `HistogramProducer`: nanometer's, with Oxia's latencies, which are kept in
/// microseconds, in milliseconds.
#[derive(Debug, Default)]
pub struct HistogramProducer(nanometer::Producer);

impl MetricProducer for HistogramProducer {
    fn produce(&self) -> Result<Vec<ScopeMetrics>, OTelSdkError> {
        let scopes = self.0.produce()?;
        Ok(scopes
            .iter()
            .map(|scope| {
                let oxia = scope.scope().name() == METER_NAME;
                let metrics = scope
                    .metrics()
                    .filter_map(|metric| histogram(metric, oxia))
                    .collect();
                ScopeMetrics::new(scope.scope().clone(), metrics)
            })
            .collect())
    }
}

/// The histogram that `metric` is, with a latency of Oxia's in milliseconds.
/// None for what isn't a histogram, which nanometer's producer doesn't give.
fn histogram(metric: &Metric, oxia: bool) -> Option<Metric> {
    let data = match metric.data() {
        AggregatedMetrics::U64(MetricData::Histogram(latencies))
            if oxia && metric.unit() == Unit::MILLISECONDS.0 =>
        {
            AggregatedMetrics::F64(in_milliseconds(latencies).into())
        }
        AggregatedMetrics::U64(MetricData::Histogram(data)) => {
            AggregatedMetrics::U64(data.clone().into())
        }
        AggregatedMetrics::F64(MetricData::Histogram(data)) => {
            AggregatedMetrics::F64(data.clone().into())
        }
        AggregatedMetrics::I64(MetricData::Histogram(data)) => {
            AggregatedMetrics::I64(data.clone().into())
        }
        _ => return None,
    };
    Some(Metric::new(
        metric.name().to_owned(),
        metric.description().to_owned(),
        metric.unit().to_owned(),
        data,
    ))
}

fn in_milliseconds(latencies: &HistogramData<u64>) -> HistogramData<f64> {
    let points = latencies
        .data_points()
        .map(|point| {
            HistogramDataPoint::new(
                point.attributes().cloned().collect(),
                point
                    .bounds()
                    .map(|bound| bound / MICROS_PER_MILLI)
                    .collect(),
                point.bucket_counts().collect(),
                point.sum() as f64 / MICROS_PER_MILLI,
            )
        })
        .collect();
    HistogramData::new(
        points,
        latencies.start_time(),
        latencies.time(),
        latencies.temporality(),
    )
}

#[cfg(test)]
mod tests;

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

use std::hint::black_box;
use std::time::Duration;

use oxia_alloc_counter::allocations;
use oxia_runtime::Simulation;

use super::*;
use crate::metric::gather;

/// The buckets, the sums and the counts of each kind of histogram, with Go's
/// bounds, units and names.
#[test]
fn test_histogram_exported_data() {
    let labels = [KeyValue::new("test", "exported")];
    let counts = new_count_histogram("test_histogram_counts", "counts", &labels);
    let sizes = new_bytes_histogram("test_histogram_sizes", "sizes", &labels);
    let latencies = new_latency_histogram("test_histogram_latencies", "latencies", &labels);
    let sim = Simulation::new(1);
    let runtime = sim.runtime();

    counts.record(3);
    counts.record(1_000_001);
    sizes.record(100);
    sim.block_on(async {
        let timer = latencies.timer(&runtime);
        runtime.sleep(Duration::from_micros(1_500)).await;
        timer.done();
    });

    let text = gather();
    let prefix = "{otel_scope_name=\"oxia\",otel_scope_schema_url=\"\",otel_scope_version=\"\",test=\"exported\"";
    let expected_counts = [
        "# HELP test_histogram_counts counts",
        "# TYPE test_histogram_counts histogram",
        &format!("test_histogram_counts_bucket{prefix},le=\"1\"}} 0"),
        &format!("test_histogram_counts_bucket{prefix},le=\"5\"}} 1"),
        &format!("test_histogram_counts_bucket{prefix},le=\"1e+06\"}} 1"),
        &format!("test_histogram_counts_bucket{prefix},le=\"+Inf\"}} 2"),
        &format!("test_histogram_counts_sum{prefix}}} 1.000004e+06"),
        &format!("test_histogram_counts_count{prefix}}} 2"),
    ];
    for line in expected_counts {
        assert!(text.contains(&format!("{line}\n")), "{line}");
    }
    let expected_sizes = [
        "# TYPE test_histogram_sizes_bytes histogram",
        &format!("test_histogram_sizes_bytes_bucket{prefix},le=\"16\"}} 0"),
        &format!("test_histogram_sizes_bytes_bucket{prefix},le=\"128\"}} 1"),
        &format!("test_histogram_sizes_bytes_bucket{prefix},le=\"8.388608e+06\"}} 1"),
        &format!("test_histogram_sizes_bytes_sum{prefix}}} 100"),
    ];
    for line in expected_sizes {
        assert!(text.contains(&format!("{line}\n")), "{line}");
    }
    let expected_latencies = [
        "# TYPE test_histogram_latencies_milliseconds histogram",
        &format!("test_histogram_latencies_milliseconds_bucket{prefix},le=\"0.1\"}} 0"),
        &format!("test_histogram_latencies_milliseconds_bucket{prefix},le=\"1\"}} 0"),
        &format!("test_histogram_latencies_milliseconds_bucket{prefix},le=\"2\"}} 1"),
        &format!("test_histogram_latencies_milliseconds_bucket{prefix},le=\"50000\"}} 1"),
        &format!("test_histogram_latencies_milliseconds_sum{prefix}}} 1.5"),
        &format!("test_histogram_latencies_milliseconds_count{prefix}}} 1"),
    ];
    for line in expected_latencies {
        assert!(text.contains(&format!("{line}\n")), "{line}");
    }
}

/// A timer records the time elapsed since it started, on the runtime's clock,
/// and a latency past the last bound lands in the last bucket.
#[test]
fn test_timer_records_elapsed_time() {
    let labels = [KeyValue::new("test", "timer")];
    let latencies = new_latency_histogram("test_timer_latencies", "", &labels);
    let sim = Simulation::new(1);
    let runtime = sim.runtime();

    sim.block_on(async {
        let timer = latencies.timer(&runtime);
        runtime.sleep(Duration::from_millis(2)).await;
        timer.done();
        let timer = latencies.timer(&runtime);
        runtime.sleep(Duration::from_secs(3600)).await;
        timer.done();
    });

    let text = gather();
    let prefix = "test_timer_latencies_milliseconds";
    let labels = "otel_scope_name=\"oxia\",otel_scope_schema_url=\"\",otel_scope_version=\"\",test=\"timer\"";
    assert!(text.contains(&format!("{prefix}_bucket{{{labels},le=\"2\"}} 1\n")));
    assert!(text.contains(&format!("{prefix}_bucket{{{labels},le=\"50000\"}} 1\n")));
    assert!(text.contains(&format!("{prefix}_bucket{{{labels},le=\"+Inf\"}} 2\n")));
    assert!(text.contains(&format!("{prefix}_sum{{{labels}}} 3.600002e+06\n")));
}

/// Recording allocates nothing (D39).
#[test]
fn test_histogram_record_allocates_nothing() {
    let sizes = new_bytes_histogram("test_histogram_allocations", "", &[]);
    let latencies = new_latency_histogram("test_histogram_allocations_latency", "", &[]);
    let sim = Simulation::new(1);
    let runtime = sim.runtime();

    let (n, ()) = allocations(|| {
        sizes.record(black_box(100));
        latencies.timer(&runtime).done();
    });

    assert_eq!(n, 0);
}

/// The histograms of i64 and f64 go out as they are, and what isn't a histogram
/// doesn't go out.
#[test]
fn test_histogram_converts_only_histograms() {
    let now = std::time::SystemTime::now();
    let point = HistogramDataPoint::new(Vec::new(), vec![1.0], vec![0, 1], 2_i64);
    let data = HistogramData::new(
        vec![point],
        now,
        now,
        opentelemetry_sdk::metrics::Temporality::Cumulative,
    );
    let i64s = Metric::new(
        "i64s".to_owned(),
        String::new(),
        String::new(),
        AggregatedMetrics::I64(MetricData::Histogram(data)),
    );
    let converted = histogram(&i64s, true).unwrap();
    assert!(matches!(
        converted.data(),
        AggregatedMetrics::I64(MetricData::Histogram(_))
    ));

    let point = HistogramDataPoint::new(Vec::new(), vec![1.0], vec![0, 1], 2.0_f64);
    let data = HistogramData::new(
        vec![point],
        now,
        now,
        opentelemetry_sdk::metrics::Temporality::Cumulative,
    );
    let f64s = Metric::new(
        "f64s".to_owned(),
        String::new(),
        Unit::MILLISECONDS.0.to_owned(),
        AggregatedMetrics::F64(MetricData::Histogram(data)),
    );
    let converted = histogram(&f64s, true).unwrap();
    assert!(matches!(
        converted.data(),
        AggregatedMetrics::F64(MetricData::Histogram(_))
    ));

    let gauge = opentelemetry_sdk::metrics::data::Gauge::new(
        vec![opentelemetry_sdk::metrics::data::GaugeDataPoint::new(
            Vec::new(),
            1_i64,
        )],
        None,
        now,
    );
    let gauge = Metric::new(
        "gauge".to_owned(),
        String::new(),
        String::new(),
        AggregatedMetrics::I64(MetricData::Gauge(gauge)),
    );
    assert!(histogram(&gauge, true).is_none());
}

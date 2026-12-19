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

use std::time::SystemTime;

use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::data::{Gauge, GaugeDataPoint, HistogramDataPoint};
use opentelemetry_sdk::metrics::{SdkMeterProvider, Temporality};
use prometheus::{Registry, TextEncoder};

use super::*;

/// A histogram that the SDK records is given the same by the official exporter
/// and by the collector, from the same data: the name with its unit, the
/// labels and their order, the scope's, the buckets.
#[test]
fn test_family_is_the_exporters() {
    let scope = InstrumentationScope::builder("test")
        .with_version("1.0")
        .with_schema_url("https://example.com/schema")
        .build();
    let attributes = [KeyValue::new("shard", "1"), KeyValue::new("a.name", "x")];
    let bounds = [1.0, 5.0, 10.0];
    let registry = Registry::new();
    let exporter = opentelemetry_prometheus::exporter()
        .with_registry(registry.clone())
        .without_target_info()
        .build()
        .unwrap();
    let provider = SdkMeterProvider::builder().with_reader(exporter).build();
    let meter = provider.meter_with_scope(scope.clone());
    let latencies = meter
        .f64_histogram("test.latency")
        .with_unit("ms")
        .with_description("latencies")
        .with_boundaries(bounds.to_vec())
        .build();
    let sizes = meter
        .u64_histogram("test_size")
        .with_unit("By")
        .with_description("sizes")
        .with_boundaries(bounds.to_vec())
        .build();
    for value in [0.5, 3.0, 3.5, 20.0] {
        latencies.record(value, &attributes);
    }
    for value in [2, 7] {
        sizes.record(value, &attributes);
    }
    let encoder = TextEncoder::new();
    let expected = encoder.encode_to_string(&registry.gather()).unwrap();

    let now = SystemTime::now();
    let latencies = Metric::new(
        "test.latency",
        "latencies",
        "ms",
        AggregatedMetrics::F64(MetricData::Histogram(Histogram::new(
            vec![HistogramDataPoint::new(
                attributes.to_vec(),
                bounds.to_vec(),
                vec![1, 2, 0, 1],
                27.0,
            )],
            now,
            now,
            Temporality::Cumulative,
        ))),
    );
    let sizes = Metric::new(
        "test_size",
        "sizes",
        "By",
        AggregatedMetrics::U64(MetricData::Histogram(Histogram::new(
            vec![HistogramDataPoint::new(
                attributes.to_vec(),
                bounds.to_vec(),
                vec![0, 1, 1, 0],
                9_u64,
            )],
            now,
            now,
            Temporality::Cumulative,
        ))),
    );
    let scope_labels = scope_labels(&scope);
    let families: Vec<_> = [latencies, sizes]
        .iter()
        .map(|metric| family(metric, &scope_labels).unwrap())
        .collect();
    assert_eq!(encoder.encode_to_string(&families).unwrap(), expected);
    provider.shutdown().unwrap();
}

#[test]
fn test_family_of_an_i64_histogram() {
    let now = SystemTime::now();
    let metric = Metric::new(
        "test_i64",
        "",
        "",
        AggregatedMetrics::I64(MetricData::Histogram(Histogram::new(
            vec![HistogramDataPoint::new(
                Vec::new(),
                vec![1.0],
                vec![1, 1],
                7_i64,
            )],
            now,
            now,
            Temporality::Cumulative,
        ))),
    );
    let family = family(&metric, &[]).unwrap();
    assert_eq!(family.name(), "test_i64");
    let histogram = family.get_metric()[0].get_histogram();
    assert_eq!(histogram.get_sample_sum(), 7.0);
    assert_eq!(histogram.get_sample_count(), 2);
}

/// What isn't a histogram is left out: nanometer's producer gives none.
#[test]
fn test_family_leaves_out_what_isnt_a_histogram() {
    let now = SystemTime::now();
    let metric = Metric::new(
        "test_gauge",
        "",
        "",
        AggregatedMetrics::U64(MetricData::Gauge(Gauge::new(
            vec![GaugeDataPoint::new(Vec::new(), 1_u64)],
            None,
            now,
        ))),
    );
    assert!(family(&metric, &[]).is_none());
}

/// The collector has no descriptions: the registry doesn't check what it
/// gives, which changes with the histograms that are recorded.
#[test]
fn test_collector_has_no_descriptions() {
    assert!(HistogramCollector::default().desc().is_empty());
}

#[test]
fn test_unit_suffix() {
    let cases = [
        ("ms", Some("milliseconds")),
        ("By", Some("bytes")),
        ("1", Some("ratio")),
        ("", None),
        ("count", None),
        ("{entry}", None),
        ("m/s", Some("meters_per_second")),
        ("1/s", Some("per_second")),
        ("ms/s", Some("per_second")),
        ("x/y", Some("per_year")),
        ("x/z", None),
    ];
    for (unit, suffix) in cases {
        assert_eq!(unit_suffix(unit).as_deref(), suffix, "{unit}");
    }
}

#[test]
fn test_sanitize_name() {
    assert_eq!(sanitize_name("a.b-c:d_e"), "a_b_c:d_e");
    assert_eq!(sanitize_name("1x"), "_1x");
}

#[test]
fn test_sanitize_label() {
    assert_eq!(sanitize_label("a.b-c:d_e"), "a_b_c:d_e");
}

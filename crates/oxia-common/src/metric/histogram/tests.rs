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
use std::thread;
use std::time::Duration;

use oxia_alloc_counter::allocations;

use super::*;
use crate::metric::gather;

/// The buckets, the sums and the counts of each kind of histogram: Go's
/// bounds, units and names for the sizes and the counts, and nanometer's for
/// the latencies, in seconds (D47).
#[test]
fn test_histogram_exported_data() {
    let labels = [KeyValue::new("test", "exported")];
    let counts = new_count_histogram("test_histogram_counts", "counts", &labels);
    let sizes = new_bytes_histogram("test_histogram_sizes", "sizes", &labels);
    let latencies = new_latency_histogram("test_histogram_latencies", "latencies", &labels);

    counts.record(3);
    counts.record(1_000_001);
    sizes.record(100);
    latencies.record(Duration::ZERO);
    latencies.record(Duration::from_micros(1_500));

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
        "# HELP test_histogram_latencies_seconds latencies",
        "# TYPE test_histogram_latencies_seconds histogram",
        &format!("test_histogram_latencies_seconds_bucket{prefix},le=\"1e-05\"}} 1"),
        &format!("test_histogram_latencies_seconds_bucket{prefix},le=\"2e-05\"}} 1"),
        &format!("test_histogram_latencies_seconds_bucket{prefix},le=\"5e-05\"}} 1"),
        &format!("test_histogram_latencies_seconds_bucket{prefix},le=\"0.0001\"}} 1"),
        &format!("test_histogram_latencies_seconds_bucket{prefix},le=\"0.001\"}} 1"),
        &format!("test_histogram_latencies_seconds_bucket{prefix},le=\"0.002\"}} 2"),
        &format!("test_histogram_latencies_seconds_bucket{prefix},le=\"10\"}} 2"),
        &format!("test_histogram_latencies_seconds_bucket{prefix},le=\"+Inf\"}} 2"),
        &format!("test_histogram_latencies_seconds_count{prefix}}} 2"),
    ];
    for line in expected_latencies {
        assert!(text.contains(&format!("{line}\n")), "{line}");
    }
    // nanometer keeps the sum in ticks of the CPU's counter
    let sum = value(
        &text,
        &format!("test_histogram_latencies_seconds_sum{prefix}}}"),
    );
    assert!((sum - 0.0015).abs() < 1e-6, "{sum}");
}

/// A timer records the time elapsed since it started, and a latency past the
/// last bound lands in the last bucket. The timer reads the CPU's counter, not
/// the runtime's clock (D47), so this test waits in real time, unlike the
/// others (D26).
#[test]
fn test_timer_records_elapsed_time() {
    let labels = [KeyValue::new("test", "timer")];
    let latencies = new_latency_histogram("test_timer_latencies", "", &labels);
    let prefix = "test_timer_latencies_seconds";
    let labels = "otel_scope_name=\"oxia\",otel_scope_schema_url=\"\",otel_scope_version=\"\",test=\"timer\"";

    let timer = latencies.timer();
    thread::sleep(Duration::from_millis(2));
    drop(timer);
    let sum = value(&gather(), &format!("{prefix}_sum{{{labels}}}"));
    assert!(sum >= 0.002, "{sum}");

    latencies.record(Duration::from_secs(3600));
    let text = gather();
    assert!(text.contains(&format!("{prefix}_bucket{{{labels},le=\"10\"}} 1\n")));
    assert!(text.contains(&format!("{prefix}_bucket{{{labels},le=\"+Inf\"}} 2\n")));
    let sum = value(&text, &format!("{prefix}_sum{{{labels}}}"));
    assert!((sum - 3600.0).abs() < 60.0, "{sum}");
}

/// Recording allocates nothing (D39).
#[test]
fn test_histogram_record_allocates_nothing() {
    let sizes = new_bytes_histogram("test_histogram_allocations", "", &[]);
    let latencies = new_latency_histogram("test_histogram_allocations_latency", "", &[]);

    let (n, ()) = allocations(|| {
        sizes.record(black_box(100));
        drop(latencies.timer());
    });

    assert_eq!(n, 0);
}

/// The value of the series `series` in the text format `text`.
fn value(text: &str, series: &str) -> f64 {
    text.lines()
        .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("no {series} in:\n{text}"))
        .parse()
        .unwrap()
}

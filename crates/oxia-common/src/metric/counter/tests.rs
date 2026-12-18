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

use oxia_alloc_counter::allocations;

use super::*;
use crate::metric::{gather, labels_for_shard};

/// The values that the counters export, cumulative, with a series for each set
/// of labels, whichever handle adds to it.
#[test]
fn test_counter_exported_data() {
    let shard1 = labels_for_shard("default", 1);
    let shard2 = labels_for_shard("default", 2);
    let ops = new_counter("test_counter_ops", "ops", Unit::DIMENSIONLESS, &shard1);
    let ops2 = new_counter("test_counter_ops", "ops", Unit::DIMENSIONLESS, &shard2);
    let active = new_up_down_counter(
        "test_counter_active",
        "active",
        Unit::DIMENSIONLESS,
        &shard1,
    );
    new_counter(
        "test_counter_untouched",
        "untouched",
        Unit::DIMENSIONLESS,
        &shard1,
    );
    let text = gather();
    assert_eq!(sample(&text, "test_counter_ops_total", &shard1), Some(0.0));
    assert_eq!(
        sample(&text, "test_counter_untouched_total", &shard1),
        Some(0.0)
    );

    ops.inc();
    ops.add(5);
    new_counter("test_counter_ops", "ops", Unit::DIMENSIONLESS, &shard1).add(2);
    new_counter("test_counter_global", "global", Unit::DIMENSIONLESS, &[]).inc();
    active.inc();
    active.inc();
    active.dec();
    active.sub(1);
    new_up_down_counter(
        "test_counter_active",
        "active",
        Unit::DIMENSIONLESS,
        &shard2,
    )
    .sub(3);
    let text = gather();
    assert_eq!(sample(&text, "test_counter_ops_total", &shard1), Some(8.0));
    assert_eq!(sample(&text, "test_counter_ops_total", &shard2), Some(0.0));
    assert_eq!(sample(&text, "test_counter_global_total", &[]), Some(1.0));
    assert_eq!(sample(&text, "test_counter_active", &shard1), Some(0.0));
    assert_eq!(sample(&text, "test_counter_active", &shard2), Some(-3.0));
    assert!(text.contains("# TYPE test_counter_ops_total counter\n"));
    assert!(text.contains("# TYPE test_counter_active gauge\n"));

    ops.add(10);
    drop(ops2);
    let text = gather();
    assert_eq!(sample(&text, "test_counter_ops_total", &shard1), Some(18.0));
}

/// The unit goes in the name, as Go's exporter puts it.
#[test]
fn test_counter_unit_in_name() {
    let labels = [KeyValue::new("test", "unit")];
    new_counter("test_counter_appended", "", Unit::BYTES, &labels).add(3);
    new_counter("test_counter_trims", "", Unit("count"), &labels).inc();

    let text = gather();

    assert_eq!(
        sample(&text, "test_counter_appended_bytes_total", &labels),
        Some(3.0)
    );
    assert_eq!(
        sample(&text, "test_counter_trims_count_total", &labels),
        Some(1.0)
    );
}

/// Adding allocates nothing (D39).
#[test]
fn test_counter_add_allocates_nothing() {
    let counter = new_counter("test_counter_allocations", "", Unit::DIMENSIONLESS, &[]);
    let up_down = new_up_down_counter(
        "test_counter_allocations_up_down",
        "",
        Unit::DIMENSIONLESS,
        &[],
    );

    let (n, ()) = allocations(|| {
        counter.inc();
        counter.add(black_box(2));
        up_down.inc();
        up_down.dec();
        up_down.add(black_box(-2));
        up_down.sub(black_box(2));
    });

    assert_eq!(n, 0);
}

/// The value of the series of `name` whose labels include `labels`.
fn sample(text: &str, name: &str, labels: &[KeyValue]) -> Option<f64> {
    text.lines().find_map(|line| {
        let (series, value) = line.rsplit_once(' ')?;
        let rest = series.strip_prefix(name)?;
        if !(rest.is_empty() || rest.starts_with('{')) {
            return None;
        }
        let matches = labels.iter().all(|label| {
            let pair = format!("{}=\"{}\"", label.key, label.value.as_str());
            rest.contains(&pair)
        });
        matches.then(|| value.parse().unwrap())
    })
}

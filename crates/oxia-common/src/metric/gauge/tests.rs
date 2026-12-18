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

use super::*;
use crate::metric::gather;

#[test]
fn test_gauge_unregister_stops_observing() {
    let labels = [KeyValue::new("shard", 1_i64)];
    let gauge = new_gauge("test_gauge", "", Unit::DIMENSIONLESS, &labels, || 42);
    let text = gather();
    assert!(text.contains("# TYPE test_gauge_ratio gauge\n"));
    assert!(
        text.contains("test_gauge_ratio{otel_scope_name=\"oxia\",otel_scope_schema_url=\"\",otel_scope_version=\"\",shard=\"1\"} 42\n")
    );

    gauge.unregister();

    assert!(!gather().contains("test_gauge_ratio{"));
}

#[test]
fn test_sync_gauge_record() {
    let labels = [KeyValue::new("shard", 1_i64)];
    let gauge = new_sync_gauge("test_sync_gauge", "", Unit("count"), &labels);
    assert!(!gather().contains("test_sync_gauge_count{"));

    gauge.record(5);
    gauge.record(7);

    let series = "test_sync_gauge_count{otel_scope_name=\"oxia\",otel_scope_schema_url=\"\",otel_scope_version=\"\",shard=\"1\"}";
    assert!(gather().contains(&format!("{series} 7\n")));
    drop(gauge);
    assert!(!gather().contains(series));
}

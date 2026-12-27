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

//! Oxia's metrics, as `common/metric` and `oxiad/common/metric` are in Go:
//! counters, gauges and histograms under Go's names, units and labels, and the
//! endpoint that serves them to Prometheus. The latencies are the exception:
//! they are nanometer's, in seconds (D47).
//!
//! The handles are nanometer's (docs/rust/1-goals.md): a counter or a histogram
//! is owned by the thread that records it, a core, and records with a plain
//! load and store, allocating nothing. They are created on the core that
//! records them, when the shard, the log or the connection that they measure is.
//!
//! The metrics are those of the process, as Go's global meter provider has
//! them: [`meter_provider`] is one per process, [`gather`] gives all of it,
//! roble's metrics included, and [`PrometheusMetrics`] serves it.

mod collector;
mod counter;
mod error;
mod gauge;
pub mod grpc;
mod histogram;
mod meters;
mod metrics;
mod options;
mod unit;

pub use counter::{Counter, UpDownCounter, new_counter, new_up_down_counter};
pub use error::StartError;
pub use gauge::{Gauge, SyncGauge, new_gauge, new_sync_gauge};
pub use histogram::{
    Histogram, LatencyHistogram, new_bytes_histogram, new_count_histogram, new_latency_histogram,
};
pub use meters::{labels_for_shard, meter};
pub use metrics::{PrometheusMetrics, gather, meter_provider};
pub use opentelemetry::KeyValue;
pub use options::MetricOptions;
pub use unit::Unit;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();

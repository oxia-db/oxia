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
//! the meter of the process, Go's units and the labels of a shard, and the
//! text format for Prometheus of what they record; the counters, gauges and
//! histograms under Go's names, and the endpoint that serves them to
//! Prometheus.
//!
//! The handles are nanometer's (docs/rust/1-goals.md): a counter or a histogram
//! is owned by the thread that records it, a core, and records with a plain
//! load and store, allocating nothing. They are created on the core that
//! records them, when the shard, the log or the connection that they measure is.
//!
//! The metrics are those of the process, as Go's global meter provider has
//! them: [`meter_provider`] is one per process, as nanometer's registry, which
//! every handle records into, is, and [`gather`] gives all of it, roble's
//! metrics included; [`PrometheusMetrics`] serves it.

mod counter;
mod gauge;
mod histogram;
mod meters;
mod metrics;
mod unit;

pub use counter::{Counter, UpDownCounter, new_counter, new_up_down_counter};
pub use gauge::{Gauge, SyncGauge, new_gauge, new_sync_gauge};
pub use histogram::{
    Histogram, HistogramProducer, LatencyHistogram, Timer, new_bytes_histogram,
    new_count_histogram, new_latency_histogram,
};
pub use meters::{METER_NAME, get_meter, labels_for_shard};
pub use metrics::{PrometheusMetrics, StartError, gather, meter_provider};
pub use opentelemetry::KeyValue;
pub use unit::Unit;

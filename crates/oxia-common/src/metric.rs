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
//! text format for Prometheus of what they record.
//!
//! The metrics are those of the process, as Go's global meter provider has
//! them: [`meter_provider`] is one per process, and [`gather`] gives all
//! of it, roble's metrics included.

mod meters;
mod metrics;
mod unit;

pub use meters::{METER_NAME, labels_for_shard};
pub use metrics::{gather, meter_provider};
pub use opentelemetry::KeyValue;
pub use unit::Unit;

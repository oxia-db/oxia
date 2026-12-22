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

use std::cell::RefCell;

use oxia_metrics::{
    Counter, KeyValue, LatencyHistogram, SyncGauge, Unit, new_counter, new_latency_histogram,
    new_sync_gauge,
};

pub(crate) struct Metrics {
    pub(crate) append_latency: LatencyHistogram,
    pub(crate) append_bytes: Counter,
    pub(crate) read_latency: LatencyHistogram,
    pub(crate) read_bytes: Counter,
    pub(crate) trim_ops: Counter,
    pub(crate) read_errors: Counter,
    pub(crate) write_errors: Counter,
    pub(crate) sync_latency: LatencyHistogram,
    active_entries: RefCell<Option<SyncGauge>>,
}

impl Metrics {
    pub(crate) fn new(labels: &[KeyValue]) -> Metrics {
        Metrics {
            append_latency: new_latency_histogram(
                "oxia_server_wal_append_latency",
                "The time it takes to append entries to the WAL",
                labels,
            ),
            append_bytes: new_counter(
                "oxia_server_wal_append",
                "Bytes appended to the WAL",
                Unit::BYTES,
                labels,
            ),
            read_latency: new_latency_histogram(
                "oxia_server_wal_read_latency",
                "The time it takes to read an entry from the WAL",
                labels,
            ),
            read_bytes: new_counter(
                "oxia_server_wal_read",
                "Bytes read from the WAL",
                Unit::BYTES,
                labels,
            ),
            trim_ops: new_counter(
                "oxia_server_wal_trim_count",
                "The number of trim operations happening on the WAL",
                Unit::NONE,
                labels,
            ),
            read_errors: new_counter(
                "oxia_server_wal_read_errors_count",
                "The number of IO errors in the WAL read operations",
                Unit::NONE,
                labels,
            ),
            write_errors: new_counter(
                "oxia_server_wal_write_errors_count",
                "The number of IO errors in the WAL read operations",
                Unit::NONE,
                labels,
            ),
            sync_latency: new_latency_histogram(
                "oxia_server_wal_sync_latency",
                "The time it takes to fsync the wal data on disk",
                labels,
            ),
            active_entries: RefCell::new(Some(new_sync_gauge(
                "oxia_server_wal_entries_count",
                "The number of active entries in the wal",
                Unit::NONE,
                labels,
            ))),
        }
    }

    pub(crate) fn record_entries(&self, entries: i64) {
        let gauge = self.active_entries.borrow();
        gauge.iter().for_each(|gauge| gauge.record(entries));
    }

    pub(crate) fn unregister_entries(&self) {
        drop(self.active_entries.borrow_mut().take());
    }
}

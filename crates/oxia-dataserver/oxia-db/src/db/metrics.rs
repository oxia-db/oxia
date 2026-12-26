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

//! The metrics of a database, as Go's `db.go` has them.

use oxia_metrics::{Counter, KeyValue, LatencyHistogram, Unit, new_counter, new_latency_histogram};

/// What a database records of its calls.
#[derive(Debug)]
pub(super) struct Metrics {
    pub(super) batch_write_latency: LatencyHistogram,
    pub(super) get_latency: LatencyHistogram,
    pub(super) list_latency: LatencyHistogram,
    pub(super) puts: Counter,
    pub(super) deletes: Counter,
    pub(super) delete_ranges: Counter,
    pub(super) gets: Counter,
    pub(super) sequence_updates: Counter,
    pub(super) lists: Counter,
    pub(super) range_scans: Counter,
}

impl Metrics {
    /// The metrics of the shard of `labels`.
    pub(super) fn new(labels: &[KeyValue]) -> Self {
        let counter = |name, description| new_counter(name, description, Unit::NONE, labels);
        Metrics {
            batch_write_latency: new_latency_histogram(
                "oxia_server_db_batch_write_latency",
                "The time it takes to write a batch in the db",
                labels,
            ),
            get_latency: new_latency_histogram(
                "oxia_server_db_get_latency",
                "The time it takes to get from the db",
                labels,
            ),
            list_latency: new_latency_histogram(
                "oxia_server_db_list_latency",
                "The time it takes to read a list from the db",
                labels,
            ),
            puts: counter(
                "oxia_server_db_puts_count",
                "The total number of put operations",
            ),
            deletes: counter(
                "oxia_server_db_deletes_count",
                "The total number of delete operations",
            ),
            delete_ranges: counter(
                "oxia_server_db_delete_ranges_count",
                "The total number of delete ranges operations",
            ),
            gets: counter(
                "oxia_server_db_gets_count",
                "The total number of get operations",
            ),
            sequence_updates: counter(
                "oxia_server_db_get_sequence_updates_count",
                "The total number of get sequence updates operations",
            ),
            lists: counter(
                "oxia_server_db_lists_count",
                "The total number of list operations",
            ),
            range_scans: counter(
                "oxia_server_db_range_scans_count",
                "The total number of range-scan operations",
            ),
        }
    }
}

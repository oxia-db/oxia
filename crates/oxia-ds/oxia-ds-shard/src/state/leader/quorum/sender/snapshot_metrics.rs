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

//! What a leader records of the snapshots that it sends.

use oxia_metrics::{Counter, KeyValue, LatencyHistogram, Unit, new_counter, new_latency_histogram};

/// What a leader records of the snapshots that it sends to a member, as Go's
/// `followerCursor` does.
pub(in crate::state::leader::quorum) struct SnapshotMetrics {
    pub(super) transfer_time: LatencyHistogram,
    pub(super) started: Counter,
    pub(super) completed: Counter,
    pub(super) failed: Counter,
    pub(super) bytes_sent: Counter,
}

impl SnapshotMetrics {
    pub(in crate::state::leader::quorum) fn new(
        observer: bool,
        namespace: &str,
        shard: i64,
        follower: &str,
    ) -> Self {
        let labels = [
            KeyValue::new("namespace", namespace.to_owned()),
            KeyValue::new("shard", shard),
            KeyValue::new("follower", follower.to_owned()),
        ];
        let count = Unit::NONE;
        if observer {
            SnapshotMetrics {
                transfer_time: new_latency_histogram(
                    "oxia_server_observer_snapshots_transfer_time",
                    "The time taken to transfer a full snapshot to an observer",
                    &labels,
                ),
                started: new_counter(
                    "oxia_server_observer_snapshots_started_count",
                    "The number of DB snapshots started for observers",
                    count,
                    &labels,
                ),
                completed: new_counter(
                    "oxia_server_observer_snapshots_completed_count",
                    "The number of DB snapshots completed for observers",
                    count,
                    &labels,
                ),
                failed: new_counter(
                    "oxia_server_observer_snapshots_failed_count",
                    "The number of DB snapshots failed for observers",
                    count,
                    &labels,
                ),
                bytes_sent: new_counter(
                    "oxia_server_observer_snapshots_sent",
                    "The amount of data sent as snapshot to observers",
                    Unit::BYTES,
                    &labels,
                ),
            }
        } else {
            SnapshotMetrics {
                transfer_time: new_latency_histogram(
                    "oxia_server_snapshots_transfer_time",
                    "The time taken to transfer a full snapshot",
                    &labels,
                ),
                started: new_counter(
                    "oxia_server_snapshots_started_count",
                    "The number of DB snapshots started",
                    count,
                    &labels,
                ),
                completed: new_counter(
                    "oxia_server_snapshots_completed_count",
                    "The number of DB snapshots completed",
                    count,
                    &labels,
                ),
                failed: new_counter(
                    "oxia_server_snapshots_failed_count",
                    "The number of DB snapshots failed",
                    count,
                    &labels,
                ),
                bytes_sent: new_counter(
                    "oxia_server_snapshots_sent",
                    "The amount of data sent as snapshot",
                    Unit::BYTES,
                    &labels,
                ),
            }
        }
    }
}

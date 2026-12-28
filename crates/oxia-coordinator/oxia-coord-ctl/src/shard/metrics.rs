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

//! The metrics of a shard, under the names that Go's exporter gives them: it puts the unit `count` in them.

use oxia_metrics::{
    Counter, LatencyHistogram, SyncGauge, Unit, labels_for_shard, new_counter,
    new_latency_histogram, new_sync_gauge,
};

#[derive(Debug)]
pub(super) struct ShardMetrics {
    /// From the start of an election until its leader leads.
    pub(super) election_latency: LatencyHistogram,
    pub(super) elections_failed: Counter,
    /// Of the fence, whether it reaches its quorum or not.
    pub(super) new_term_latency: LatencyHistogram,
    pub(super) become_leader_latency: LatencyHistogram,
    /// The term that is stored. It leaves the export with the controller, where Go's says -1 from the
    /// deletion of the shard until then.
    pub(super) term: SyncGauge,
}

impl ShardMetrics {
    pub(super) fn new(namespace: &str, shard: i64) -> Self {
        let labels = labels_for_shard(namespace, shard);
        let latency = |name, description| new_latency_histogram(name, description, &labels);
        ShardMetrics {
            election_latency: latency(
                "oxia_coordinator_leader_election_latency",
                "The time it takes to elect a leader for the shard",
            ),
            elections_failed: new_counter(
                "oxia_coordinator_leader_election_failed_count",
                "The number of failed leader elections",
                Unit::NONE,
                &labels,
            ),
            new_term_latency: latency(
                "oxia_coordinator_new_term_quorum_latency",
                "The time it takes to take the ensemble of data servers to a new term",
            ),
            become_leader_latency: latency(
                "oxia_coordinator_become_leader_latency",
                "The time it takes for the new elected leader to start",
            ),
            term: new_sync_gauge(
                "oxia_coordinator_term_count",
                "The term of the shard",
                Unit::NONE,
                &labels,
            ),
        }
    }
}

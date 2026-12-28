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

//! The metrics of a shard, under the names that Go's exporter gives them.

use oxia_metrics::{LatencyHistogram, labels_for_shard, new_latency_histogram};

#[derive(Debug)]
pub(super) struct ShardMetrics {
    /// Of the fence, whether it reaches its quorum or not.
    pub(super) new_term_latency: LatencyHistogram,
}

impl ShardMetrics {
    pub(super) fn new(namespace: &str, shard: i64) -> Self {
        let labels = labels_for_shard(namespace, shard);
        let latency = |name, description| new_latency_histogram(name, description, &labels);
        ShardMetrics {
            new_term_latency: latency(
                "oxia_coordinator_new_term_quorum_latency",
                "The time it takes to take the ensemble of data servers to a new term",
            ),
        }
    }
}

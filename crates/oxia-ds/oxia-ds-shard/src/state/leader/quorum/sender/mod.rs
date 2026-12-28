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

//! The entries that a leader sends to another member, from
//! `follower_cursor.go`: a snapshot first to one too far behind the log, then a
//! stream of the durable entries after the last one that the member acknowledged.

mod replication_sender;
mod snapshot_metrics;
mod target;

pub(super) use self::replication_sender::ReplicationSender;
pub(super) use self::snapshot_metrics::SnapshotMetrics;
pub(super) use self::target::{Downstream, Target, split_metadata};

#[cfg(test)]
#[path = "../../../../test/state/leader/quorum/sender/mod.rs"]
mod tests;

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

mod downstream;
mod sending;
mod snapshot_metrics;

pub(super) use self::downstream::{Downstream, Target, split_metadata};
pub(super) use self::sending::Sending;
pub(super) use self::snapshot_metrics::SnapshotMetrics;

#[cfg(test)]
#[path = "../../../../test/state/leader/quorum/downstream/mod.rs"]
mod tests;

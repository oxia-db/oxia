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

//! The Lease that says which coordinator leads, and the rules of client-go's `tools/leaderelection`, which
//! the Go coordinators follow too: here without the clock and the network, which are the election's.

use std::time::{Duration, Instant, SystemTime};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::micro_time::format_micro_time;

#[cfg(test)]
#[path = "../test/kubernetes/lease.rs"]
mod tests;

/// A Lease, as the API server keeps it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Lease {
    /// All but the record. An update sends it back as it was, with the `resourceVersion` that it is for:
    /// the API server refuses it once someone else changed the Lease.
    #[serde(flatten)]
    object: Map<String, Value>,
    /// Who holds it.
    #[serde(rename = "spec", default)]
    pub record: LeaseRecord,
}

/// Who holds a Lease, and since when, as client-go's `LeaderElectionRecord`.
///
/// Its times are for people: nothing here reads them, as the clocks of two machines may disagree.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct LeaseRecord {
    /// The name of the coordinator that leads, or an empty one once it gave the Lease up.
    pub holder_identity: String,
    /// How long the Lease is the holder's after each renewal.
    pub lease_duration_seconds: i32,
    /// When the holder took the Lease.
    pub acquire_time: Option<String>,
    /// When the holder renewed it last.
    pub renew_time: Option<String>,
    /// How many times it went to another holder.
    pub lease_transitions: i32,
}

impl Lease {
    /// A new Lease.
    pub fn new(name: &str, record: LeaseRecord) -> Self {
        let mut object = Map::new();
        object.insert("apiVersion".to_owned(), json!("coordination.k8s.io/v1"));
        object.insert("kind".to_owned(), json!("Lease"));
        object.insert("metadata".to_owned(), json!({ "name": name }));
        Self { object, record }
    }
}

impl LeaseRecord {
    /// The record of `holder`, who takes the Lease at `time` for `seconds`, and is its first holder.
    pub fn new(holder: &str, seconds: i32, time: SystemTime) -> Self {
        let time = format_micro_time(time);
        Self {
            holder_identity: holder.to_owned(),
            lease_duration_seconds: seconds,
            acquire_time: Some(time.clone()),
            renew_time: Some(time),
            lease_transitions: 0,
        }
    }

    /// The record to store in place of this one, for the holder of `candidate` to take the Lease, or to
    /// renew it, or `None` while someone else holds it, as client-go's `tryAcquireOrRenew` decides.
    ///
    /// Someone else holds it for as long as this record says, from `seen_at`: when this process saw it
    /// change, and not when the record says that it was renewed.
    pub fn succeeded_by(
        &self,
        mut candidate: Self,
        seen_at: Instant,
        now: Instant,
    ) -> Option<Self> {
        if self.holder_identity == candidate.holder_identity {
            candidate.acquire_time.clone_from(&self.acquire_time);
            candidate.lease_transitions = self.lease_transitions;
            return Some(candidate);
        }
        let seconds = u64::try_from(self.lease_duration_seconds).unwrap_or(0);
        if !self.holder_identity.is_empty() && now < seen_at + Duration::from_secs(seconds) {
            return None;
        }
        candidate.lease_transitions = self.lease_transitions.saturating_add(1);
        Some(candidate)
    }

    /// The record with which its holder gives the Lease up at `time`, as client-go's `release` writes it:
    /// anyone can take it at once.
    pub fn released(&self, time: SystemTime) -> Self {
        Self {
            lease_transitions: self.lease_transitions,
            ..Self::new("", 1, time)
        }
    }
}

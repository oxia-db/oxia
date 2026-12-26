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

//! What the puts of a simulated test did, to check what the cluster keeps.

use std::collections::BTreeMap;

use oxia_error::{ProtocolError, Status};
use oxia_proto::io::oxia::proto::v1::{GetResponse, PutResponse, Status as KvStatus};

/// The puts that a test made, each with what it learned of it, by key: a put
/// that the cluster acknowledged, one that it refused, for its version or
/// because the server doesn't lead the shard, and one whose call failed, which
/// the cluster may or may not have applied, as when its response is lost after
/// the leader committed it.
///
/// A test makes the puts of a key one after the other, each of a value of its
/// own, so that a read tells which put it sees. [`check`](Self::check) holds
/// a read of a key to what the puts allow: the value of the last acknowledged
/// put, or of a put after it whose call failed; the version of that put, or a
/// later one; and as many modifications as the puts that can have been
/// applied, each once.
#[derive(Debug, Default)]
pub struct History {
    keys: BTreeMap<String, Vec<Put>>,
}

#[derive(Debug)]
struct Put {
    value: Vec<u8>,
    outcome: Outcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    /// Acknowledged, with the version id that it made.
    Acked(i64),
    /// Refused: not applied, and never will be.
    Refused,
    /// Its call failed: unknown, maybe applied.
    Unknown,
}

impl History {
    /// An empty history.
    #[must_use]
    pub fn new() -> Self {
        History::default()
    }

    /// Records the put of `value` in `key`, which ended with `result`.
    ///
    /// # Panics
    ///
    /// If a put of `key` already had `value`: each put has a value of its own.
    pub fn record(&mut self, key: &str, value: &[u8], result: &Result<PutResponse, Status>) {
        let outcome = match result {
            Ok(put) if put.status == KvStatus::OK => {
                Outcome::Acked(put.version.as_option().map_or(-1, |v| v.version_id))
            }
            Ok(_) => Outcome::Refused,
            Err(status) if is_not_leader(status) => Outcome::Refused,
            Err(_) => Outcome::Unknown,
        };
        let puts = self.keys.entry(key.to_owned()).or_default();
        assert!(
            puts.iter().all(|put| put.value != value),
            "a put of {key:?} already had the value {value:?}"
        );
        puts.push(Put {
            value: value.to_vec(),
            outcome,
        });
    }

    /// The keys that the test put, in their order.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.keys.keys().map(String::as_str)
    }

    /// The puts that were refused: the key and the value of each.
    pub fn refused(&self) -> impl Iterator<Item = (&str, &[u8])> {
        self.keys.iter().flat_map(|(key, puts)| {
            let refused = puts.iter().filter(|put| put.outcome == Outcome::Refused);
            refused.map(move |put| (key.as_str(), put.value.as_slice()))
        })
    }

    /// How many puts were acknowledged, and how many may have been applied.
    #[must_use]
    pub fn counts(&self) -> (usize, usize) {
        let puts = self.keys.values().flatten();
        let acked = puts
            .clone()
            .filter(|put| matches!(put.outcome, Outcome::Acked(_)));
        let unknown = puts.filter(|put| put.outcome == Outcome::Unknown);
        (acked.count(), unknown.count())
    }

    /// Checks `read`, what a read of `key` found once the puts ended.
    ///
    /// # Errors
    ///
    /// What the read shows that the cluster did wrong: an acknowledged put
    /// lost, a put applied twice, or puts applied out of their order.
    pub fn check(&self, key: &str, read: Option<&GetResponse>) -> Result<(), String> {
        let puts = self.keys.get(key).map_or(&[][..], Vec::as_slice);
        let last_acked = puts
            .iter()
            .rposition(|put| matches!(put.outcome, Outcome::Acked(_)));
        let acked = puts
            .iter()
            .filter(|put| matches!(put.outcome, Outcome::Acked(_)))
            .count();
        let unknown = puts
            .iter()
            .filter(|put| put.outcome == Outcome::Unknown)
            .count();
        let Some(read) = read else {
            return match last_acked {
                None => Ok(()),
                Some(i) => Err(format!("{key:?}: the acknowledged put {i} is lost")),
            };
        };
        let value = read.value.as_deref().unwrap_or_default();
        let version = read.version.as_option().cloned().unwrap_or_default();
        let Some(i) = puts.iter().position(|put| put.value == value) else {
            return Err(format!("{key:?}: {value:?} is the value of no put"));
        };
        match (puts[i].outcome, last_acked) {
            (Outcome::Refused, _) => {
                return Err(format!("{key:?}: the refused put {i} is applied"));
            }
            (_, Some(last)) if i < last => {
                return Err(format!(
                    "{key:?}: put {i} is the last one applied, before the acknowledged put {last}"
                ));
            }
            (Outcome::Acked(id), _) if version.version_id != id => {
                return Err(format!(
                    "{key:?}: put {i} has version {}, but was acknowledged with {id}",
                    version.version_id
                ));
            }
            _ => {}
        }
        if let Some(Outcome::Acked(id)) = last_acked.map(|last| puts[last].outcome)
            && version.version_id < id
        {
            return Err(format!(
                "{key:?}: version {} is before {id}",
                version.version_id
            ));
        }
        // The first put of a key makes it with no modification
        let applied = usize::try_from(version.modifications_count + 1).unwrap_or_default();
        if applied < acked || applied > acked + unknown {
            return Err(format!(
                "{key:?}: {applied} puts applied, of {acked} acknowledged and {unknown} unknown"
            ));
        }
        Ok(())
    }
}

/// Whether the call failed with `NodeIsNotLeader`, which promises that no leader
/// took the write: the client makes it again on the leader.
fn is_not_leader(status: &Status) -> bool {
    ProtocolError::from_status(status) == Some(ProtocolError::NodeIsNotLeader)
}

#[cfg(test)]
#[path = "test/history.rs"]
mod tests;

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

//! A version of the assignments, with what the requests look up in it and what the clients get,
//! and those of a standalone server.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;

use buffa::Message;
use bytes::Bytes;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    Int32HashRange, NamespaceShardsAssignment, ShardAssignment, ShardAssignments, ShardKeyRouter,
};
use oxia_proto::replication::KeySortingType;

/// A version of the assignments: what the requests look up in it, and what the clients that ask
/// for the assignments get. The ctl makes it, once, and the data slots share it.
#[derive(Debug, Default)]
pub struct Assignments {
    /// The leader of each shard, as the coordinator names it: empty when it
    /// names none.
    leaders: HashMap<i64, Vec<u8>>,
    /// The authorities that the requests may name.
    allowed_authorities: HashSet<Vec<u8>>,
    answers: Answers,
}

/// What a client gets of a version: the message with the assignments of its namespace only, as Go's
/// `filterByNamespace`, without the authorities that the requests may name, nor the fields of the
/// whole message that the server doesn't know.
#[derive(Debug)]
enum Answers {
    /// The one of each namespace, encoded, which all its clients share.
    Encoded(HashMap<String, Bytes>),
    /// Those of a standalone server, which leads every shard: the message, which names no leader.
    /// Each client gets the authority that it connected to as the leader, so its answer is its own.
    Standalone(ShardAssignments),
}

impl Default for Answers {
    fn default() -> Self {
        Answers::Encoded(HashMap::new())
    }
}

impl From<ShardAssignments> for Assignments {
    fn from(message: ShardAssignments) -> Self {
        let mut assignments = Assignments::without_answers(&message);
        let answers = message.namespaces.into_iter().map(|(name, namespace)| {
            let answer = encode_answer(&name, namespace);
            (name, answer)
        });
        assignments.answers = Answers::Encoded(answers.collect());
        assignments
    }
}

impl Assignments {
    /// The assignments of a standalone server, which [`generate_assignments`] makes: each client
    /// gets as the leader of every shard the authority that it connected to.
    #[must_use]
    pub(crate) fn standalone(message: ShardAssignments) -> Self {
        let assignments = Assignments::without_answers(&message);
        Assignments {
            answers: Answers::Standalone(message),
            ..assignments
        }
    }

    /// What the requests look up in `message`.
    fn without_answers(message: &ShardAssignments) -> Self {
        let namespaces = message.namespaces.values();
        let leaders = namespaces
            .flat_map(|namespace| &namespace.assignments)
            .map(|assignment| (assignment.shard, assignment.leader.clone()))
            .collect();
        Assignments {
            leaders,
            allowed_authorities: message.allowed_authorities.iter().cloned().collect(),
            answers: Answers::default(),
        }
    }

    /// The leader of `shard`: None for a shard that they don't have, or that they name no
    /// leader for.
    #[must_use]
    pub(crate) fn leader(&self, shard: i64) -> Option<&[u8]> {
        let leader = self.leaders.get(&shard)?;
        (!leader.is_empty()).then_some(leader)
    }

    /// Whether a request may name `authority`: any in a standalone server, else one that they
    /// allow.
    #[must_use]
    pub(crate) fn allows(&self, authority: &str) -> bool {
        self.is_standalone() || self.allowed_authorities.contains(authority.as_bytes())
    }

    /// Whether the server runs standalone: the leader of every shard is then the authority that
    /// each client connected to.
    #[must_use]
    pub(crate) fn is_standalone(&self) -> bool {
        matches!(self.answers, Answers::Standalone(_))
    }

    /// Whether they have the namespace `name`.
    #[must_use]
    pub(crate) fn has_namespace(&self, name: &str) -> bool {
        match &self.answers {
            Answers::Encoded(answers) => answers.contains_key(name),
            Answers::Standalone(message) => message.namespaces.contains_key(name),
        }
    }

    /// What a client of the namespace `name` gets, encoded: an empty message if they don't have the
    /// namespace. In a standalone server, `leader` leads every shard.
    pub(super) fn answer(&self, name: &str, leader: Option<&[u8]>) -> Bytes {
        match &self.answers {
            Answers::Encoded(answers) => answers.get(name).cloned().unwrap_or_default(),
            Answers::Standalone(message) => {
                let Some(mut namespace) = message.namespaces.get(name).cloned() else {
                    return Bytes::new();
                };
                for assignment in &mut namespace.assignments {
                    assignment.leader = leader.unwrap_or_default().to_vec();
                }
                encode_answer(name, namespace)
            }
        }
    }
}

/// The message with the namespace `name` only.
fn encode_answer(name: &str, namespace: NamespaceShardsAssignment) -> Bytes {
    let answer = ShardAssignments {
        namespaces: [(name.to_owned(), namespace)].into_iter().collect(),
        ..Default::default()
    };
    answer.encode_to_bytes()
}

/// What the log of a new version is read for, in order and as text: the leader
/// of each shard of each namespace, and the authorities.
pub(crate) struct Logged<'a>(pub(crate) &'a ShardAssignments);

impl fmt::Debug for Logged<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = |bytes: &Vec<u8>| bytes.escape_ascii().to_string();
        let leaders = |namespace: &NamespaceShardsAssignment| -> BTreeMap<_, _> {
            let shards = namespace.assignments.iter();
            shards.map(|s| (s.shard, text(&s.leader))).collect()
        };
        let namespaces = self.0.namespaces.iter();
        let namespaces: BTreeMap<_, _> = namespaces.map(|(name, n)| (name, leaders(n))).collect();
        let authorities: BTreeSet<_> = self.0.allowed_authorities.iter().map(text).collect();
        f.debug_struct("Assignments")
            .field("leaders", &namespaces)
            .field("allowed_authorities", &authorities)
            .finish_non_exhaustive()
    }
}

/// The assignments that a standalone server gives itself, as Go's
/// `NewStandaloneShardAssignmentDispatcher`: the namespace `default`, with
/// `num_shards` shards, whose keys follow `key_sorting`. They name no
/// leader ([`Assignments::standalone`]).
///
/// # Panics
///
/// If `num_shards` is 0, as Go's.
#[must_use]
pub(crate) fn generate_assignments(
    num_shards: u32,
    key_sorting: KeySortingType,
) -> ShardAssignments {
    let assignments = generate_shards(0, num_shards)
        .into_iter()
        .map(|shard| ShardAssignment {
            shard: shard.id,
            shard_boundaries: Some(
                Int32HashRange {
                    min_hash_inclusive: shard.min,
                    max_hash_inclusive: shard.max,
                    ..Default::default()
                }
                .into(),
            ),
            ..Default::default()
        })
        .collect();
    let namespace = NamespaceShardsAssignment {
        assignments,
        shard_key_router: ShardKeyRouter::XXHASH3.into(),
        key_sorting: key_sorting.to_key_sorting().into(),
        ..Default::default()
    };
    ShardAssignments {
        namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
            .into_iter()
            .collect(),
        ..Default::default()
    }
}

/// A shard, and the range of the hashes of the keys that it holds, as Go's
/// `Shard`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Shard {
    /// The id of the shard.
    id: i64,
    /// The first hash of the range.
    min: u32,
    /// The last hash of the range, included.
    max: u32,
}

/// The `num_shards` shards of a namespace, numbered from `base_id`, as Go's
/// `GenerateShards` of `oxiad/common/sharding`: each holds a range of the same size, but the last one,
/// which ends at the last hash.
///
/// The ranges are computed as Go's, with its `uint32` arithmetic, which
/// wraps: with one shard, the size of a range wraps to 0, and the shard holds
/// every hash all the same.
///
/// # Panics
///
/// If `num_shards` is 0, as Go's division by zero.
fn generate_shards(base_id: i64, num_shards: u32) -> Vec<Shard> {
    let size = (u32::MAX / num_shards).wrapping_add(1);
    (0..num_shards)
        .map(|i| {
            let min = i.wrapping_mul(size);
            let max = if i == num_shards - 1 {
                u32::MAX
            } else {
                min.wrapping_add(size).wrapping_sub(1)
            };
            Shard {
                id: base_id + i64::from(i),
                min,
                max,
            }
        })
        .collect()
}

#[cfg(test)]
#[path = "../test/assignments/assignments.rs"]
mod tests;

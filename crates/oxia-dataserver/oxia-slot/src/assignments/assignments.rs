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

use std::collections::{HashMap, HashSet};

use buffa::Message;
use bytes::Bytes;
use oxia_proto::io::oxia::proto::v1::{NamespaceShardsAssignment, ShardAssignments};

/// A version of the assignments: what the requests look up in it, and what the clients that ask
/// for the assignments get. The ctl slot makes it, once, and the data slots share it.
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
    /// The assignments of a standalone server, which the ctl slot generates: each client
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

#[cfg(test)]
#[path = "../test/assignments/assignments.rs"]
mod tests;

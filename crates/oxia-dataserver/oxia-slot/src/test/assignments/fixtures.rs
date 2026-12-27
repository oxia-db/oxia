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

//! The assignments that the tests give a data slot.

use std::sync::Arc;
use std::task::Poll;

use buffa::Message;
use oxia_db::tests::poll_now;
use oxia_error::Status;
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    Int32HashRange, NamespaceShardsAssignment, ShardAssignment, ShardAssignments, ShardKeyRouter,
};
use oxia_proto::replication::KeySortingType;

use crate::assignments::{Assignments, ClientUpdates, SlotAssignments};
use crate::ctl::initial_shards::generate_assignments;

/// The leader of the clients of a server that isn't standalone, which nothing asks for.
pub(crate) fn no_leader() -> Result<Vec<u8>, Status> {
    unreachable!("the server isn't standalone")
}

/// The assignments of one namespace, `default`, with one shard that `leader`
/// leads, as Go's `singleShardAssignments`.
pub(crate) fn single_shard_assignments(leader: &str) -> ShardAssignments {
    assignments(vec![(
        DEFAULT_NAMESPACE,
        namespace(vec![shard_assignment(0, leader, 0, u32::MAX)]),
    )])
}

/// The assignments of [`single_shard_assignments`], which allow the
/// authorities `allowed`.
pub(crate) fn assignments_with_authorities(leader: &str, allowed: &[&str]) -> ShardAssignments {
    ShardAssignments {
        allowed_authorities: allowed.iter().map(|a| a.as_bytes().to_vec()).collect(),
        ..single_shard_assignments(leader)
    }
}

/// The assignments of a standalone server, whose namespace has `num_shards` shards.
pub(crate) fn standalone(num_shards: u32, key_sorting: KeySortingType) -> SlotAssignments {
    let slot_assignments = SlotAssignments::new();
    let assignments = generate_assignments(num_shards, key_sorting);
    slot_assignments.update(Arc::new(Assignments::standalone(assignments)));
    slot_assignments
}

/// Applies `assignments` to `slot_assignments`, as the version that the ctl slot makes of
/// them.
pub(crate) fn update(slot_assignments: &SlotAssignments, assignments: ShardAssignments) {
    slot_assignments.update(Arc::new(assignments.into()));
}

/// The assignments of `namespaces`, by name.
pub(crate) fn assignments(namespaces: Vec<(&str, NamespaceShardsAssignment)>) -> ShardAssignments {
    ShardAssignments {
        namespaces: namespaces
            .into_iter()
            .map(|(name, namespace)| (name.to_owned(), namespace))
            .collect(),
        ..Default::default()
    }
}

/// A namespace of `assignments`, whose keys are routed by their hash.
pub(crate) fn namespace(assignments: Vec<ShardAssignment>) -> NamespaceShardsAssignment {
    NamespaceShardsAssignment {
        assignments,
        shard_key_router: ShardKeyRouter::XXHASH3.into(),
        ..Default::default()
    }
}

/// The shard `id`, that `leader` leads, with the hashes from `min` to `max`,
/// as Go's `newShardAssignment`.
pub(crate) fn shard_assignment(id: i64, leader: &str, min: u32, max: u32) -> ShardAssignment {
    ShardAssignment {
        shard: id,
        leader: leader.as_bytes().to_vec(),
        shard_boundaries: Some(
            Int32HashRange {
                min_hash_inclusive: min,
                max_hash_inclusive: max,
                ..Default::default()
            }
            .into(),
        ),
        ..Default::default()
    }
}

/// `message`, with the field 99, that it doesn't know, as a later version of
/// the coordinator could add it.
pub(crate) fn with_unknown_field<M: Message>(message: &M) -> M {
    let mut encoded = message.encode_to_vec();
    // The tag of the field 99, a varint, and its value, 1
    encoded.extend_from_slice(&[0x98, 0x06, 0x01]);
    M::decode_from_slice(&encoded).unwrap()
}

/// What `updates` gives now, decoded.
pub(crate) fn next(updates: &mut ClientUpdates) -> Poll<Option<ShardAssignments>> {
    let next = poll_now(updates.next());
    next.map(|answer| answer.map(|answer| ShardAssignments::decode_from_slice(&answer).unwrap()))
}

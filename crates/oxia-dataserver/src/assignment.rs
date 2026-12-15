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

//! The shard assignments, as `oxiad/dataserver/assignment` is in Go: the
//! namespaces, their shards and the leader of each, as the coordinator sends
//! them. Each core keeps a copy of the latest, which it sends to the clients
//! that ask for them, checks the authority of the requests against, and names
//! the leader of a shard from (`docs/rust/3-routing.md` §9).
//!
//! Not ported yet: the part of Go's dispatcher that the control thread takes,
//! which receives the assignments that the coordinator pushes, logs them,
//! makes the server ready once the first arrive, and sends them to every core;
//! the stream of a client, which comes with the gRPC server; and the gauge of
//! the clients, which comes with the metrics.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use oxia_common::constant::{DEFAULT_NAMESPACE, ProtocolError};
use oxia_common::rpc::authority;
use oxia_common::rpc::grpc::{Code, Status};
use oxia_common::sharding::generate_shards;
use oxia_proto::io::oxia::proto::v1::{
    Int32HashRange, NamespaceShardsAssignment, ShardAssignment, ShardAssignments, ShardKeyRouter,
};
use oxia_proto::replication::KeySortingType;

/// A core's copy of the shard assignments, as Go's `shardAssignmentDispatcher`.
///
/// The core owns it: it applies each version that the control thread sends
/// it, and closes it, or drops it, when the server shuts down. The stream of
/// each client that asks for the assignments borrows what it shares through a
/// [`ClientUpdates`]. The tasks of a core run one at a time, and none of them
/// holds a borrow across a wait: they need no lock.
#[derive(Debug, Default)]
pub struct ShardAssignmentsDispatcher {
    shared: Rc<Shared>,
}

/// What the dispatcher shares with the streams of its clients.
#[derive(Debug, Default)]
struct Shared {
    /// Whether the server runs standalone: it leads every shard, and the
    /// assignments name as their leader the authority that each client
    /// connected to.
    standalone: bool,
    current: RefCell<Current>,
    /// Whether the dispatcher is closed: the streams of the clients end.
    closed: Cell<bool>,
    /// The task of the stream of each client, while it waits for new
    /// assignments, in the order the clients came: a simulation wakes them in
    /// the same order at every run.
    clients: RefCell<Vec<Rc<RefCell<Option<Waker>>>>>,
}

/// The latest assignments, and what the requests look up in them.
#[derive(Debug, Default)]
struct Current {
    /// The number of the versions so far: 0 until the first arrives.
    version: u64,
    assignments: ShardAssignments,
    /// The leader of each shard, as the assignments name it: empty when they
    /// name none.
    leaders: HashMap<i64, Vec<u8>>,
    /// The authorities that the requests may name.
    allowed_authorities: HashSet<Vec<u8>>,
}

impl Shared {
    /// Wakes the streams that wait, to send the new assignments, or to end.
    fn wake_clients(&self) {
        for slot in self.clients.borrow().iter() {
            let waker = slot.borrow_mut().take();
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

impl ShardAssignmentsDispatcher {
    /// A copy that has no assignments yet, as Go's
    /// `NewShardAssignmentDispatcher`: it refuses the clients until the first
    /// arrive.
    pub fn new() -> Self {
        Self::default()
    }

    /// The assignments of a standalone server, as Go's
    /// `NewStandaloneShardAssignmentDispatcher`: the namespace `default`, with
    /// `num_shards` shards, whose keys follow `key_sorting`. They name no
    /// leader: each client gets as the leader of every shard the authority
    /// that it connected to.
    ///
    /// # Panics
    ///
    /// If `num_shards` is 0, as Go's.
    pub fn standalone(num_shards: u32, key_sorting: KeySortingType) -> Self {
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
        let dispatcher = ShardAssignmentsDispatcher {
            shared: Rc::new(Shared {
                standalone: true,
                ..Default::default()
            }),
        };
        dispatcher.update(ShardAssignments {
            namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
                .into_iter()
                .collect(),
            ..Default::default()
        });
        dispatcher
    }

    /// Applies a new version of the assignments, and wakes the streams of the
    /// clients to send it, as Go's `updateShardAssignment`.
    pub fn update(&self, assignments: ShardAssignments) {
        let leaders = assignments
            .namespaces
            .values()
            .flat_map(|namespace| &namespace.assignments)
            .map(|assignment| (assignment.shard, assignment.leader.clone()))
            .collect();
        let allowed_authorities = assignments.allowed_authorities.iter().cloned().collect();
        let mut current = self.shared.current.borrow_mut();
        *current = Current {
            version: current.version + 1,
            assignments,
            leaders,
            allowed_authorities,
        };
        drop(current);
        self.shared.wake_clients();
    }

    /// Whether the assignments arrived, as Go's `Initialized`: a standalone
    /// server has them from the start.
    pub fn initialized(&self) -> bool {
        self.shared.current.borrow().version > 0
    }

    /// The leader of `shard`, as the assignments name it, as Go's `GetLeader`:
    /// `None` for a shard that they don't have, or that they name no leader
    /// for, where Go's is empty, which its leader hint leaves out.
    pub fn leader(&self, shard: i64) -> Option<Vec<u8>> {
        let current = self.shared.current.borrow();
        let leader = current.leaders.get(&shard)?;
        (!leader.is_empty()).then(|| leader.clone())
    }

    /// Whether a request may name `authority`, as Go's `HasAuthority`: any in
    /// a standalone server, else one that the assignments allow.
    pub fn has_authority(&self, authority: &str) -> bool {
        let shared = &*self.shared;
        shared.standalone
            || shared
                .current
                .borrow()
                .allowed_authorities
                .contains(authority.as_bytes())
    }

    /// Registers the stream of a client that asks for the assignments of
    /// `namespace`, the default one if empty, as Go's `RegisterForUpdates`.
    /// In a standalone server, `authority` is the `:authority` of the request,
    /// which the client gets as the leader of every shard.
    pub fn register_for_updates(
        &self,
        namespace: &[u8],
        authority: Option<&str>,
    ) -> Result<ClientUpdates, AssignmentError> {
        let shared = &self.shared;
        let current = shared.current.borrow();
        if current.version == 0 {
            return Err(AssignmentError::NotInitialized);
        }
        let namespace = match namespace {
            b"" => DEFAULT_NAMESPACE,
            // No namespace of the assignments is anything but UTF-8
            _ => str::from_utf8(namespace).map_err(|_| AssignmentError::NamespaceNotFound)?,
        };
        if !current.assignments.namespaces.contains_key(namespace) {
            return Err(AssignmentError::NamespaceNotFound);
        }
        let leader = if shared.standalone {
            Some(authority::from_header(authority).map_err(AssignmentError::Authority)?)
        } else {
            None
        };
        let slot = Rc::default();
        shared.clients.borrow_mut().push(Rc::clone(&slot));
        Ok(ClientUpdates {
            shared: Rc::clone(shared),
            slot,
            namespace: namespace.to_owned(),
            leader: leader.map(|leader| leader.as_bytes().to_vec()),
            sent: 0,
        })
    }

    /// Closes the dispatcher, as Go's `Close`: the streams of the clients end.
    pub fn close(&self) {
        self.shared.closed.set(true);
        self.shared.wake_clients();
    }
}

impl Drop for ShardAssignmentsDispatcher {
    /// Closes the dispatcher: the streams of the clients that it leaves end.
    fn drop(&mut self) {
        self.close();
    }
}

/// The stream of a client that asks for the assignments of a namespace, as
/// the loop of Go's `RegisterForUpdates`: it gets the assignments as they are
/// when it starts, then each new version, until the dispatcher closes. A
/// client still busy with a version gets the latest one next, and none of
/// those in between, as from Go's mailbox of one.
///
/// Dropping it removes it from the clients.
#[derive(Debug)]
pub struct ClientUpdates {
    shared: Rc<Shared>,
    /// The task of the stream, while it waits.
    slot: Rc<RefCell<Option<Waker>>>,
    namespace: String,
    /// In a standalone server, the leader of every shard: the authority that
    /// the client connected to.
    leader: Option<Vec<u8>>,
    /// The version that the client got last: 0 before the first.
    sent: u64,
}

impl ClientUpdates {
    /// The next assignments to send the client: those of its namespace only,
    /// as Go's `filterByNamespace`, without the authorities that the requests
    /// may name, nor the fields of the whole message that the server doesn't
    /// know. A namespace that a later version doesn't have any more leaves
    /// them empty.
    ///
    /// The first are the latest, at once, even once the dispatcher is closed,
    /// as Go sends them before it waits. The next ones wait for a new version,
    /// or for the dispatcher to close, and are then `None`: the stream ends.
    pub async fn next(&mut self) -> Option<ShardAssignments> {
        poll_fn(|cx| {
            let shared = &*self.shared;
            if self.sent > 0 && shared.closed.get() {
                return Poll::Ready(None);
            }
            let current = shared.current.borrow();
            if current.version > self.sent {
                self.sent = current.version;
                return Poll::Ready(Some(self.filter(&current.assignments)));
            }
            *self.slot.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    /// The assignments of the namespace of the client in `assignments`, as
    /// the client gets them.
    fn filter(&self, assignments: &ShardAssignments) -> ShardAssignments {
        let mut filtered = ShardAssignments {
            namespaces: assignments
                .namespaces
                .get(&self.namespace)
                .map(|namespace| (self.namespace.clone(), namespace.clone()))
                .into_iter()
                .collect(),
            ..Default::default()
        };
        if let Some(leader) = &self.leader {
            let namespaces = filtered.namespaces.values_mut();
            for assignment in namespaces.flat_map(|namespace| &mut namespace.assignments) {
                assignment.leader.clone_from(leader);
            }
        }
        filtered
    }
}

impl Drop for ClientUpdates {
    fn drop(&mut self) {
        self.shared
            .clients
            .borrow_mut()
            .retain(|slot| !Rc::ptr_eq(slot, &self.slot));
    }
}

/// Why the dispatcher refuses the stream of a client.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AssignmentError {
    /// The assignments haven't arrived yet, as Go's `ErrNotInitialized`:
    /// `UNAVAILABLE`, which the clients retry.
    #[error("{}", ProtocolError::NotInitialized)]
    NotInitialized,
    /// The assignments have no such namespace, as Go's
    /// `ErrNamespaceNotFound`: `NOT_FOUND`.
    #[error("{}", ProtocolError::NamespaceNotFound)]
    NamespaceNotFound,
    /// A standalone server can't tell the authority that the client connected
    /// to, which its assignments name as the leader: `INTERNAL` if the request
    /// has none, else `INVALID_ARGUMENT`, as in Go.
    #[error("{}", authority_message(.0))]
    Authority(authority::AuthorityError),
}

fn authority_message(error: &authority::AuthorityError) -> String {
    match error {
        authority::AuthorityError::NotIdentified => "oxia: authority not identified".to_owned(),
        error => format!("oxia: invalid authority address: {error}"),
    }
}

/// The status of the error, as Go gives it: the code and the reason of its
/// protocol error, or a status of its own, with no reason, for the authority.
impl From<AssignmentError> for Status {
    fn from(error: AssignmentError) -> Self {
        let message = error.to_string();
        match error {
            AssignmentError::NotInitialized => ProtocolError::NotInitialized.status(message, None),
            AssignmentError::NamespaceNotFound => {
                ProtocolError::NamespaceNotFound.status(message, None)
            }
            AssignmentError::Authority(authority::AuthorityError::NotIdentified) => {
                Status::new(Code::Internal, message)
            }
            AssignmentError::Authority(authority::AuthorityError::Invalid { .. }) => {
                Status::new(Code::InvalidArgument, message)
            }
        }
    }
}

#[cfg(test)]
mod tests;

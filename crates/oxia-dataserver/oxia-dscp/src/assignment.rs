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
//! the leader of a shard from (`docs/rust/3-routing.md` §9). The calls that
//! push them and ask for them are in [`no_shard`](crate::no_shard).
//! The health of the server is told from them too, in
//! [`health`](crate::health).

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use crate::sharding::generate_shards;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_dsdp::controller::shard_director::LeaderLookup;
use oxia_error::ProtocolError;
use oxia_error::{Code, Status};
use oxia_metrics::{Unit, UpDownCounter, new_up_down_counter};
use oxia_proto::io::oxia::proto::v1::{
    Int32HashRange, NamespaceShardsAssignment, ShardAssignment, ShardAssignments, ShardKeyRouter,
};
use oxia_proto::replication::KeySortingType;
use oxia_rpc::authority;
use tokio::sync::Notify;

/// A version of the assignments: the message that the coordinator sent, and
/// what the requests look up in it.
///
/// The control slot makes it, and sends each data slot a copy of its own.
/// Nothing changes it from then on.
#[derive(Clone, Default)]
pub struct Assignments {
    message: ShardAssignments,
    /// The leader of each shard, as the message names it: empty when it names
    /// none.
    leaders: HashMap<i64, Vec<u8>>,
    /// The authorities that the requests may name.
    allowed_authorities: HashSet<Vec<u8>>,
    /// Whether the server runs standalone: it leads every shard, and the
    /// assignments name as their leader the authority that each client
    /// connected to.
    standalone: bool,
}

impl From<ShardAssignments> for Assignments {
    fn from(message: ShardAssignments) -> Self {
        let leaders = message
            .namespaces
            .values()
            .flat_map(|namespace| &namespace.assignments)
            .map(|assignment| (assignment.shard, assignment.leader.clone()))
            .collect();
        let allowed_authorities = message.allowed_authorities.iter().cloned().collect();
        Assignments {
            message,
            leaders,
            allowed_authorities,
            standalone: false,
        }
    }
}

impl Assignments {
    /// The assignments of a standalone server, as Go's
    /// `NewStandaloneShardAssignmentDispatcher`: the namespace `default`, with
    /// `num_shards` shards, whose keys follow `key_sorting`. They name no
    /// leader: each client gets as the leader of every shard the authority
    /// that it connected to.
    ///
    /// # Panics
    ///
    /// If `num_shards` is 0, as Go's.
    #[must_use]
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
        let assignments = ShardAssignments {
            namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        Assignments {
            standalone: true,
            ..assignments.into()
        }
    }
}

/// What the log of a new version is read for, in order and as text: the leader
/// of each shard of each namespace, and the authorities.
impl fmt::Debug for Assignments {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = |bytes: &Vec<u8>| bytes.escape_ascii().to_string();
        let leaders = |namespace: &NamespaceShardsAssignment| -> BTreeMap<_, _> {
            let shards = namespace.assignments.iter();
            shards.map(|s| (s.shard, text(&s.leader))).collect()
        };
        let namespaces = self.message.namespaces.iter();
        let namespaces: BTreeMap<_, _> = namespaces.map(|(name, n)| (name, leaders(n))).collect();
        let authorities: BTreeSet<_> = self.allowed_authorities.iter().map(text).collect();
        f.debug_struct("Assignments")
            .field("leaders", &namespaces)
            .field("allowed_authorities", &authorities)
            .finish_non_exhaustive()
    }
}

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
    current: RefCell<Current>,
    /// Whether the dispatcher is closed: the streams of the clients end, and
    /// those of the coordinator.
    closed: Cell<bool>,
    /// Wakes the tasks that wait for a new version, or for the dispatcher to
    /// close, other than the streams of the clients.
    changed: Notify,
    /// The task of the stream of each client, while it waits for new
    /// assignments, in the order the clients came: a simulation wakes them in
    /// the same order at every run.
    clients: RefCell<Vec<Rc<RefCell<Option<Waker>>>>>,
    active_clients: ActiveClients,
}

/// The streams of the clients, which the cores add up, as Go's gauge of the
/// clients of the server's dispatcher.
#[derive(Debug)]
struct ActiveClients(UpDownCounter);

impl Default for ActiveClients {
    fn default() -> Self {
        ActiveClients(new_up_down_counter(
            "oxia_server_shards_assignments_active_clients_count",
            "The number of client currently connected for fetching the shards assignments updates",
            Unit::NONE,
            &[],
        ))
    }
}

/// The latest assignments.
#[derive(Debug, Default)]
struct Current {
    /// The number of the versions so far: 0 until the first arrives.
    version: u64,
    assignments: Rc<Assignments>,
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
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The copy of a standalone server, which has its assignments from the start
    /// ([`Assignments::standalone`]).
    #[must_use]
    pub fn standalone(num_shards: u32, key_sorting: KeySortingType) -> Self {
        let dispatcher = Self::new();
        dispatcher.update(Rc::new(Assignments::standalone(num_shards, key_sorting)));
        dispatcher
    }

    /// Applies a new version of the assignments, and wakes the streams of the
    /// clients to send it, as Go's `updateShardAssignment`.
    pub fn update(&self, assignments: Rc<Assignments>) {
        let mut current = self.shared.current.borrow_mut();
        current.version += 1;
        current.assignments = assignments;
        drop(current);
        self.shared.changed.notify_waiters();
        self.shared.wake_clients();
    }

    /// Whether the assignments arrived, as Go's `Initialized`: a standalone
    /// server has them from the start.
    #[must_use]
    pub fn initialized(&self) -> bool {
        self.shared.current.borrow().version > 0
    }

    /// The leader of `shard`, as the assignments name it, as Go's `GetLeader`:
    /// `None` for a shard that they don't have, or that they name no leader
    /// for, where Go's is empty, which its leader hint leaves out.
    #[must_use]
    pub fn leader(&self, shard: i64) -> Option<Vec<u8>> {
        let current = self.shared.current.borrow();
        let leader = current.assignments.leaders.get(&shard)?;
        (!leader.is_empty()).then(|| leader.clone())
    }

    /// Whether a request may name `authority`, as Go's `HasAuthority`: any in
    /// a standalone server, else one that the assignments allow.
    #[must_use]
    pub fn has_authority(&self, authority: &str) -> bool {
        let assignments = &self.shared.current.borrow().assignments;
        assignments.standalone
            || assignments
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
        let namespaces = &current.assignments.message.namespaces;
        if !namespaces.contains_key(namespace) {
            return Err(AssignmentError::NamespaceNotFound);
        }
        let leader = if current.assignments.standalone {
            Some(authority::from_header(authority).map_err(AssignmentError::Authority)?)
        } else {
            None
        };
        let slot = Rc::default();
        shared.clients.borrow_mut().push(Rc::clone(&slot));
        shared.active_clients.0.inc();
        Ok(ClientUpdates {
            shared: Rc::clone(shared),
            slot,
            namespace: namespace.to_owned(),
            leader: leader.map(|leader| leader.as_bytes().to_vec()),
            sent: 0,
        })
    }

    /// Waits for the next version of the assignments, or for the dispatcher to
    /// close. The tasks of a core run one at a time, so a caller that reads
    /// what the dispatcher has, then waits, misses nothing in between.
    pub async fn changed(&self) {
        self.shared.changed.notified().await;
    }

    /// Whether the dispatcher is closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.shared.closed.get()
    }

    /// Waits for the dispatcher to close: the streams of the coordinator,
    /// which keeps them open, end then.
    pub async fn closed(&self) {
        while !self.is_closed() {
            self.changed().await;
        }
    }

    /// Closes the dispatcher, as Go's `Close`: the streams of the clients end,
    /// and those of the coordinator.
    pub fn close(&self) {
        self.shared.closed.set(true);
        self.shared.changed.notify_waiters();
        self.shared.wake_clients();
    }
}

impl LeaderLookup for ShardAssignmentsDispatcher {
    fn leader(&self, shard: i64) -> Option<Vec<u8>> {
        ShardAssignmentsDispatcher::leader(self, shard)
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
                return Poll::Ready(Some(self.filter(&current.assignments.message)));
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
        self.shared.active_clients.0.dec();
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
#[path = "test/assignment.rs"]
mod tests;

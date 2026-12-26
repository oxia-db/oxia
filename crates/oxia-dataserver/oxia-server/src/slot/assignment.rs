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

//! The shard assignments on a data slot, as `oxiad/dataserver/assignment` is in Go: the
//! slot sends them to the clients that ask for them, checks the authority of the requests
//! against them, and names the leader of a shard from them (`docs/rust/3-routing.md` §9). The
//! health of the server is told from them too.

use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};

use oxia_async::Watch;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_ctl::Assignments;
use oxia_error::{ProtocolError, Status};
use oxia_metrics::{Unit, UpDownCounter, new_up_down_counter};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_rpc::authority;
use oxia_rpc::error::AuthorityError;
use tokio::sync::Notify;

/// The latest shard assignments that a data slot has heard of, as Go's
/// `shardAssignmentDispatcher`.
///
/// The slot owns it: it [follows](Self::follow) the versions that the ctl gives, and closes
/// it, or drops it, when the server shuts down. The slots share each version, and its watch: the
/// calls read the reference that the slot keeps, which no other thread touches (D39). The stream of
/// each client that asks for the assignments borrows what it shares through a
/// [`ClientUpdates`]. The tasks of a slot run one at a time, and none of them
/// holds a borrow across a wait.
#[derive(Debug, Default)]
pub(crate) struct ShardAssignmentsDispatcher {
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

/// The streams of the clients, which the slots add up, as Go's gauge of the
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
    assignments: Arc<Assignments>,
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
    /// One that has no assignments yet, as Go's
    /// `NewShardAssignmentDispatcher`: it refuses the clients until the first
    /// arrive.
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Applies a new version of the assignments, and wakes the streams of the
    /// clients to send it, as Go's `updateShardAssignment`.
    pub(crate) fn update(&self, assignments: Arc<Assignments>) {
        let mut current = self.shared.current.borrow_mut();
        current.version += 1;
        current.assignments = assignments;
        drop(current);
        self.shared.changed.notify_waiters();
        self.shared.wake_clients();
    }

    /// Applies each version of the assignments that the ctl gives, for as long as the slot runs.
    pub(crate) async fn follow(&self, mut latest: Watch<Arc<Assignments>>) {
        loop {
            self.update(latest.next().await);
        }
    }

    /// Whether the assignments arrived, as Go's `Initialized`: a standalone
    /// server has them from the start.
    #[must_use]
    pub(crate) fn initialized(&self) -> bool {
        self.shared.current.borrow().version > 0
    }

    /// The leader of `shard`, as the assignments name it, as Go's `GetLeader`:
    /// `None` for a shard that they don't have, or that they name no leader
    /// for, where Go's is empty, which its leader hint leaves out.
    #[must_use]
    pub(crate) fn leader(&self, shard: i64) -> Option<Vec<u8>> {
        let current = self.shared.current.borrow();
        current.assignments.leader(shard).map(<[u8]>::to_vec)
    }

    /// Whether a request may name `authority`, as Go's `HasAuthority`: any in
    /// a standalone server, else one that the assignments allow.
    #[must_use]
    pub(crate) fn has_authority(&self, authority: &str) -> bool {
        self.shared.current.borrow().assignments.allows(authority)
    }

    /// Registers the stream of a client that asks for the assignments of
    /// `namespace`, the default one if empty, as Go's `RegisterForUpdates`.
    /// In a standalone server, `authority` is the `:authority` of the request,
    /// which the client gets as the leader of every shard.
    ///
    /// # Errors
    ///
    /// - [`ProtocolError::NotInitialized`]: the assignments haven't arrived yet.
    /// - [`ProtocolError::NamespaceNotFound`]: they have no such namespace.
    /// - In a standalone server, as in Go, `Internal` for a request without an authority, and
    ///   `InvalidArgument` for one that isn't a `host:port` pair.
    pub(crate) fn register_for_updates(
        &self,
        namespace: &[u8],
        authority: Option<&str>,
    ) -> Result<ClientUpdates, Status> {
        let shared = &self.shared;
        let current = shared.current.borrow();
        if current.version == 0 {
            return Err(ProtocolError::NotInitialized.into());
        }
        let namespace = match namespace {
            b"" => DEFAULT_NAMESPACE,
            // No namespace of the assignments is anything but UTF-8
            _ => str::from_utf8(namespace).map_err(|_| ProtocolError::NamespaceNotFound)?,
        };
        if current.assignments.namespace(namespace).is_none() {
            return Err(ProtocolError::NamespaceNotFound.into());
        }
        let leader = if current.assignments.is_standalone() {
            let leader = authority::from_header(authority);
            Some(leader.map_err(|error| match error {
                AuthorityError::NotIdentified => Status::internal("oxia: authority not identified"),
                error => {
                    Status::invalid_argument(format!("oxia: invalid authority address: {error}"))
                }
            })?)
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
    /// close. The tasks of a slot run one at a time, so a caller that reads
    /// what the dispatcher has, then waits, misses nothing in between.
    pub(crate) async fn changed(&self) {
        self.shared.changed.notified().await;
    }

    /// Whether the dispatcher is closed.
    #[must_use]
    pub(crate) fn is_closed(&self) -> bool {
        self.shared.closed.get()
    }

    /// Waits for the dispatcher to close: the streams of the coordinator,
    /// which keeps them open, end then.
    pub(crate) async fn closed(&self) {
        while !self.is_closed() {
            self.changed().await;
        }
    }

    /// Closes the dispatcher, as Go's `Close`: the streams of the clients end,
    /// and those of the coordinator.
    pub(crate) fn close(&self) {
        self.shared.closed.set(true);
        self.shared.changed.notify_waiters();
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
pub(crate) struct ClientUpdates {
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
    pub(crate) async fn next(&mut self) -> Option<ShardAssignments> {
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
    fn filter(&self, assignments: &Assignments) -> ShardAssignments {
        let mut filtered = ShardAssignments {
            namespaces: assignments
                .namespace(&self.namespace)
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

#[cfg(test)]
#[path = "../test/slot/assignment.rs"]
mod tests;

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

//! What a data slot has of the assignments, as `oxiad/dataserver/assignment` is in Go: the
//! slot sends them to the clients that ask for them, checks the authority of the requests
//! against them, and names the leader of a shard from them (`docs/rust/3-routing.md` §9). The
//! health of the server is told from them too.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::task::Waker;

use oxia_async::Watch;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_error::{ProtocolError, Status};
use oxia_metrics::{Unit, UpDownCounter, new_up_down_counter};
use tokio::sync::Notify;

use super::{Assignments, ClientUpdates};

/// The latest shard assignments that a data slot has heard of, as Go's
/// `shardAssignmentDispatcher`: here the ctl is what dispatches them, to every slot.
///
/// The slot owns it: it [follows](Self::follow) the versions that the ctl gives, and closes
/// it, or drops it, when the server shuts down. The slots share each version, and its watch: the
/// calls read the reference that the slot keeps, which no other thread touches (D39). The stream of
/// each client that asks for the assignments borrows what it shares through a
/// [`ClientUpdates`]. The tasks of a slot run one at a time, and none of them
/// holds a borrow across a wait.
#[derive(Debug, Default)]
pub struct SlotAssignments {
    shared: Rc<Shared>,
}

/// What the assignments of the slot share with the streams of its clients.
#[derive(Debug, Default)]
pub(super) struct Shared {
    pub(super) current: RefCell<Current>,
    /// Whether they are closed: the streams of the clients end, and those of
    /// the coordinator.
    pub(super) closed: Cell<bool>,
    /// Wakes the tasks that wait for a new version, or for the close,
    /// other than the streams of the clients.
    changed: Notify,
    /// The task of the stream of each client, while it waits for new
    /// assignments, in the order the clients came: a simulation wakes them in
    /// the same order at every run.
    pub(super) clients: RefCell<Vec<Rc<RefCell<Option<Waker>>>>>,
    pub(super) active_clients: ActiveClients,
}

/// The streams of the clients, which the slots add up, as Go's gauge of the
/// clients of the server's dispatcher.
#[derive(Debug)]
pub(super) struct ActiveClients(pub(super) UpDownCounter);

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
pub(super) struct Current {
    /// The number of the versions so far: 0 until the first arrives.
    pub(super) version: u64,
    pub(super) assignments: Arc<Assignments>,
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

impl SlotAssignments {
    /// One that has no assignments yet, as Go's
    /// `NewShardAssignmentDispatcher`: it refuses the clients until the first
    /// arrive.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies a new version of the assignments, and wakes the streams of the
    /// clients to send it, as Go's `updateShardAssignment`.
    pub fn update(&self, assignments: Arc<Assignments>) {
        let mut current = self.shared.current.borrow_mut();
        current.version += 1;
        current.assignments = assignments;
        drop(current);
        self.shared.changed.notify_waiters();
        self.shared.wake_clients();
    }

    /// Applies each version of the assignments that the ctl gives, for as long as the slot runs.
    pub async fn follow(&self, mut latest: Watch<Arc<Assignments>>) {
        loop {
            self.update(latest.next().await);
        }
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
        current.assignments.leader(shard).map(<[u8]>::to_vec)
    }

    /// Whether a request may name `authority`, as Go's `HasAuthority`: any in
    /// a standalone server, else one that the assignments allow.
    #[must_use]
    pub fn has_authority(&self, authority: &str) -> bool {
        self.shared.current.borrow().assignments.allows(authority)
    }

    /// Registers the stream of a client that asks for the assignments of
    /// `namespace`, the default one if empty, as Go's `RegisterForUpdates`.
    /// In a standalone server, the client gets what `leader` gives as the leader
    /// of every shard: the authority that it connected to. It isn't called in
    /// another server, nor before the namespace is found.
    ///
    /// # Errors
    ///
    /// - [`ProtocolError::NotInitialized`]: the assignments haven't arrived yet.
    /// - [`ProtocolError::NamespaceNotFound`]: they have no such namespace.
    /// - The one of `leader`.
    pub fn register_for_updates(
        &self,
        namespace: &[u8],
        leader: impl FnOnce() -> Result<Vec<u8>, Status>,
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
        let is_standalone = current.assignments.is_standalone();
        let leader = is_standalone.then(leader).transpose()?;
        drop(current);
        Ok(ClientUpdates::new(shared, namespace, leader))
    }

    /// Waits for the next version of the assignments, or for the close. The
    /// tasks of a slot run one at a time, so a caller that reads what there is,
    /// then waits, misses nothing in between.
    pub async fn changed(&self) {
        self.shared.changed.notified().await;
    }

    /// Whether they are closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.shared.closed.get()
    }

    /// Waits for the close: the streams of the coordinator, which keeps them
    /// open, end then.
    pub async fn closed(&self) {
        while !self.is_closed() {
            self.changed().await;
        }
    }

    /// Closes them, as Go's `Close`: the streams of the clients end, and those
    /// of the coordinator.
    pub fn close(&self) {
        self.shared.closed.set(true);
        self.shared.changed.notify_waiters();
        self.shared.wake_clients();
    }
}

impl Drop for SlotAssignments {
    /// Closes them: the streams of the clients that are left end.
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
#[path = "../test/assignments/slot_assignments.rs"]
mod tests;

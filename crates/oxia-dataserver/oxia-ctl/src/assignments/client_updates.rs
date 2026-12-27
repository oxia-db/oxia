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

//! What a client of a data slot gets of the assignments.

use std::cell::RefCell;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use oxia_proto::io::oxia::proto::v1::ShardAssignments;

use super::Assignments;
use super::slot_assignments::Shared;

#[cfg(test)]
#[path = "../test/assignments/client_updates.rs"]
mod tests;

/// The stream of a client that asks for the assignments of a namespace, as
/// the loop of Go's `RegisterForUpdates`: it gets the assignments as they are
/// when it starts, then each new version, until they are closed. A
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
    /// The updates of a new client of `namespace`, among those that `shared`
    /// has, which gets `leader`, if any, as the leader of every shard.
    pub(super) fn new(shared: &Rc<Shared>, namespace: &str, leader: Option<Vec<u8>>) -> Self {
        let slot = Rc::default();
        shared.clients.borrow_mut().push(Rc::clone(&slot));
        shared.active_clients.0.inc();
        ClientUpdates {
            shared: Rc::clone(shared),
            slot,
            namespace: namespace.to_owned(),
            leader,
            sent: 0,
        }
    }

    /// The next assignments to send the client: those of its namespace only,
    /// as Go's `filterByNamespace`, without the authorities that the requests
    /// may name, nor the fields of the whole message that the server doesn't
    /// know. A namespace that a later version doesn't have any more leaves
    /// them empty.
    ///
    /// The first are the latest, at once, even once they are closed,
    /// as Go sends them before it waits. The next ones wait for a new version,
    /// or for the close, and are then `None`: the stream ends.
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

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

use std::rc::Rc;

use bytes::Bytes;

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
/// It counts as a client until it is dropped.
#[derive(Debug)]
pub(crate) struct ClientUpdates {
    shared: Rc<Shared>,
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
        shared.active_clients.0.inc();
        ClientUpdates {
            shared: Rc::clone(shared),
            namespace: namespace.to_owned(),
            leader,
            sent: 0,
        }
    }

    /// The next assignments to send the client: the encoding of a
    /// `ShardAssignments` with its namespace only, which the clients of the
    /// namespace share, but in a standalone server. A namespace that a later
    /// version doesn't have any more leaves them empty.
    ///
    /// The first are the latest, at once, even once they are closed,
    /// as Go sends them before it waits. The next ones wait for a new version,
    /// or for the close, and are then `None`: the stream ends.
    pub(crate) async fn next(&mut self) -> Option<Bytes> {
        let shared = &*self.shared;
        loop {
            // Made before the look, so that nothing that comes after the look is missed
            let changed = shared.changed.notified();
            if self.sent > 0 && shared.closed.get() {
                return None;
            }
            {
                let current = shared.current.borrow();
                if current.version > self.sent {
                    self.sent = current.version;
                    let leader = self.leader.as_deref();
                    return Some(current.assignments.answer(&self.namespace, leader));
                }
            }
            changed.await;
        }
    }
}

impl Drop for ClientUpdates {
    fn drop(&mut self) {
        self.shared.active_clients.0.dec();
    }
}

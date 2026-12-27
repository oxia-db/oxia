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

use std::pin::pin;
use std::sync::Arc;
use std::task::Context;

use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::tests::{WakeCounter, poll_now};

use super::*;
use crate::SlotAssignments;
use crate::assignments::tests::fixtures::{
    assignments, namespace, no_leader, shard_assignment, single_shard_assignments, update,
    with_unknown_field,
};

/// A client that comes once the slot_assignments is closed gets the assignments,
/// then its stream ends, as in Go, which sends them before it waits: an
/// update after the close doesn't reach it.
#[test]
fn test_client_updates_next_after_close() {
    let slot_assignments = SlotAssignments::new();
    update(&slot_assignments, single_shard_assignments("server1"));
    slot_assignments.close();

    let mut updates = slot_assignments
        .register_for_updates(b"", no_leader)
        .unwrap();
    assert_eq!(
        poll_now(updates.next()),
        Poll::Ready(Some(single_shard_assignments("server1")))
    );
    assert_eq!(poll_now(updates.next()), Poll::Ready(None));

    update(&slot_assignments, single_shard_assignments("server2"));
    assert_eq!(poll_now(updates.next()), Poll::Ready(None));
}

/// A stream that ends, as when a send to its client fails, leaves the
/// clients, and the others get the updates.
#[test]
fn test_client_updates_dropped_leaves_the_clients() {
    let slot_assignments = SlotAssignments::new();
    update(&slot_assignments, single_shard_assignments("server1"));
    let first = slot_assignments
        .register_for_updates(b"", no_leader)
        .unwrap();
    let mut second = slot_assignments
        .register_for_updates(b"", no_leader)
        .unwrap();
    assert_eq!(second.shared.clients.borrow().len(), 2);

    drop(first);
    {
        let clients = second.shared.clients.borrow();
        assert_eq!(clients.len(), 1);
        assert!(Rc::ptr_eq(&clients[0], &second.slot));
    }

    assert!(poll_now(second.next()).is_ready());
    let wakes = Arc::new(WakeCounter::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let mut next = pin!(second.next());
    assert!(next.as_mut().poll(&mut cx).is_pending());

    update(&slot_assignments, single_shard_assignments("server2"));
    assert_eq!(wakes.count(), 1);
    assert_eq!(
        next.as_mut().poll(&mut cx),
        Poll::Ready(Some(single_shard_assignments("server2")))
    );
}

/// A client whose namespace a later version doesn't have any more gets
/// assignments without it, as from Go's filter, and its stream goes on.
#[test]
fn test_client_updates_next_without_the_namespace() {
    let slot_assignments = SlotAssignments::new();
    update(
        &slot_assignments,
        assignments(vec![
            (
                DEFAULT_NAMESPACE,
                namespace(vec![shard_assignment(0, "server1", 0, 100)]),
            ),
            (
                "other",
                namespace(vec![shard_assignment(1, "server2", 0, 100)]),
            ),
        ]),
    );
    let mut updates = slot_assignments
        .register_for_updates(b"other", no_leader)
        .unwrap();
    assert!(poll_now(updates.next()).is_ready());

    update(&slot_assignments, single_shard_assignments("server1"));
    assert_eq!(
        poll_now(updates.next()),
        Poll::Ready(Some(ShardAssignments::default()))
    );
    assert!(poll_now(updates.next()).is_pending());
}

/// The client gets the fields of its namespace that the server doesn't know,
/// as the coordinator sent them, but not those of the whole message, which Go
/// rebuilds.
#[test]
fn test_client_updates_next_keeps_the_unknown_fields_of_the_namespace() {
    let default = with_unknown_field(&namespace(vec![shard_assignment(0, "server1", 0, 100)]));
    assert!(!default.__buffa_unknown_fields.is_empty());
    let request = with_unknown_field(&assignments(vec![(DEFAULT_NAMESPACE, default.clone())]));
    assert!(!request.__buffa_unknown_fields.is_empty());

    let slot_assignments = SlotAssignments::new();
    update(&slot_assignments, request);
    let mut updates = slot_assignments
        .register_for_updates(b"", no_leader)
        .unwrap();
    let expected = assignments(vec![(DEFAULT_NAMESPACE, default)]);
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(expected)));
}

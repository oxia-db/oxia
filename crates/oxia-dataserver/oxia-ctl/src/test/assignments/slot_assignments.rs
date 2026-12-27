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
use std::task::{Context, Poll};

use oxia_db::tests::{WakeCounter, poll_now};
use oxia_metrics::gather;
use oxia_proto::io::oxia::proto::v1::KeySorting;
use oxia_proto::replication::KeySortingType;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;
use crate::assignments::tests::fixtures::{
    assignments, assignments_with_authorities, namespace, no_leader, shard_assignment,
    single_shard_assignments, standalone, update,
};

#[test]
fn test_uninitialized_assignment_dispatcher() {
    let slot_assignments = SlotAssignments::new();
    assert!(!slot_assignments.initialized());
    let err = slot_assignments
        .register_for_updates(DEFAULT_NAMESPACE.as_bytes(), no_leader)
        .unwrap_err();
    assert_eq!(
        ProtocolError::from_status(&err),
        Some(ProtocolError::NotInitialized)
    );
    assert_eq!(err.message(), "oxia: server not initialized yet");
}

#[test]
fn test_shard_assignment_dispatcher_initialized() {
    let slot_assignments = SlotAssignments::new();
    assert!(!slot_assignments.initialized());
    update(
        &slot_assignments,
        assignments(vec![(
            DEFAULT_NAMESPACE,
            namespace(vec![
                shard_assignment(0, "server1", 0, 100),
                shard_assignment(1, "server2", 100, u32::MAX),
            ]),
        )]),
    );
    assert!(slot_assignments.initialized());

    let updates = slot_assignments
        .register_for_updates(DEFAULT_NAMESPACE.as_bytes(), no_leader)
        .unwrap();
    assert_eq!(slot_assignments.shared.clients.borrow().len(), 1);
    // The client goes away
    drop(updates);
    assert!(slot_assignments.shared.clients.borrow().is_empty());
}

#[test]
fn test_shard_assignment_dispatcher_add_client() {
    let shard0_initial_assignment = shard_assignment(0, "server1", 0, 100);
    let shard1_initial_assignment = shard_assignment(1, "server2", 100, u32::MAX);
    let shard1_updated_assignment = shard_assignment(1, "server3", 100, u32::MAX);

    let slot_assignments = SlotAssignments::new();
    let request = assignments(vec![(
        DEFAULT_NAMESPACE,
        namespace(vec![
            shard0_initial_assignment.clone(),
            shard1_initial_assignment,
        ]),
    )]);
    update(&slot_assignments, request.clone());

    // Should get the whole assignment as they arrived from controller
    let mut updates = slot_assignments
        .register_for_updates(DEFAULT_NAMESPACE.as_bytes(), no_leader)
        .unwrap();
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(request)));

    let request = assignments(vec![(
        DEFAULT_NAMESPACE,
        namespace(vec![shard0_initial_assignment, shard1_updated_assignment]),
    )]);
    update(&slot_assignments, request.clone());

    // Should get the assignment update as they arrived from controller
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(request.clone())));
    drop(updates);

    // Should get the whole assignment with the update applied
    let mut updates = slot_assignments
        .register_for_updates(DEFAULT_NAMESPACE.as_bytes(), no_leader)
        .unwrap();
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(request)));
}

#[test]
fn test_shard_assignment_dispatcher_multiple_namespaces() {
    let default = namespace(vec![
        shard_assignment(0, "server0", 0, 100),
        shard_assignment(1, "server1", 100, u32::MAX),
    ]);
    let test_ns_1 = namespace(vec![
        shard_assignment(2, "server1", 0, 100),
        shard_assignment(3, "server2", 100, u32::MAX),
    ]);
    let test_ns_2 = namespace(vec![
        shard_assignment(4, "server3", 0, 100),
        shard_assignment(5, "server4", 100, u32::MAX),
    ]);
    let slot_assignments = SlotAssignments::new();
    update(
        &slot_assignments,
        assignments(vec![
            ("default", default.clone()),
            ("test-ns-1", test_ns_1.clone()),
            ("test-ns-2", test_ns_2),
        ]),
    );

    let mut updates = slot_assignments
        .register_for_updates(b"test-ns-1", no_leader)
        .unwrap();
    let expected = assignments(vec![("test-ns-1", test_ns_1)]);
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(expected)));

    // If namespace is not passed, it will use "default"
    let mut updates = slot_assignments
        .register_for_updates(b"", no_leader)
        .unwrap();
    let expected = assignments(vec![("default", default)]);
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(expected)));

    // If the namespace is not valid, we'll get an error
    let err = slot_assignments
        .register_for_updates(b"non-valid-namespace", no_leader)
        .unwrap_err();
    let not_found = Some(ProtocolError::NamespaceNotFound);
    assert_eq!(ProtocolError::from_status(&err), not_found);
    assert_eq!(err.message(), "oxia: namespace not found");
    // As for one that is not UTF-8, which Go doesn't find either
    let err = slot_assignments
        .register_for_updates(b"\xff", no_leader)
        .unwrap_err();
    assert_eq!(ProtocolError::from_status(&err), not_found);
}

#[test]
fn test_shard_assignment_dispatcher_get_leader() {
    let slot_assignments = SlotAssignments::new();
    update(
        &slot_assignments,
        assignments(vec![(
            DEFAULT_NAMESPACE,
            namespace(vec![
                shard_assignment(0, "server1:6649", 0, 100),
                shard_assignment(1, "server2:6649", 100, u32::MAX),
            ]),
        )]),
    );

    assert_eq!(slot_assignments.leader(0), Some(b"server1:6649".to_vec()));
    assert_eq!(slot_assignments.leader(1), Some(b"server2:6649".to_vec()));
    assert_eq!(slot_assignments.leader(999), None);

    // Update assignments - shard 1 moves to server3
    update(
        &slot_assignments,
        assignments(vec![(
            DEFAULT_NAMESPACE,
            namespace(vec![
                shard_assignment(0, "server1:6649", 0, 100),
                shard_assignment(1, "server3:6649", 100, u32::MAX),
            ]),
        )]),
    );

    assert_eq!(slot_assignments.leader(0), Some(b"server1:6649".to_vec()));
    assert_eq!(slot_assignments.leader(1), Some(b"server3:6649".to_vec()));
}

#[test]
fn test_shard_assignment_dispatcher_has_authority() {
    let slot_assignments = SlotAssignments::new();
    // Not before the assignments allow it
    assert!(!slot_assignments.has_authority("server1:6648"));

    update(
        &slot_assignments,
        assignments_with_authorities(
            "server1:6648",
            &["server1:6648", "server1:6649", "bootstrap:6648"],
        ),
    );

    assert!(slot_assignments.has_authority("server1:6648"));
    assert!(slot_assignments.has_authority("server1:6649"));
    assert!(slot_assignments.has_authority("bootstrap:6648"));
    assert!(!slot_assignments.has_authority("other:6648"));
}

/// A standalone server takes any authority: its assignments allow none.
#[test]
fn test_shard_assignment_dispatcher_has_authority_standalone() {
    let slot_assignments = standalone(1, KeySortingType::UNKNOWN);
    assert!(slot_assignments.has_authority("other:6648"));
}

/// The checks that every public request makes allocate nothing.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_shard_assignment_dispatcher_has_authority_allocations() {
    let slot_assignments = SlotAssignments::new();
    update(
        &slot_assignments,
        assignments_with_authorities("server1:6648", &["server1:6648", "bootstrap:6648"]),
    );
    let (n, checks) = allocated_bytes(|| {
        (
            slot_assignments.initialized(),
            slot_assignments.has_authority("server1:6648"),
            slot_assignments.has_authority("other:6648"),
        )
    });
    assert_eq!(checks, (true, true, false));
    assert_eq!(n, 0);
}

#[test]
fn test_shard_assignment_dispatcher_client_assignments_do_not_include_authorities() {
    let slot_assignments = SlotAssignments::new();
    let request = assignments_with_authorities("server1:6648", &["server1:6648", "bootstrap:6648"]);
    update(&slot_assignments, request.clone());

    let mut updates = slot_assignments
        .register_for_updates(DEFAULT_NAMESPACE.as_bytes(), no_leader)
        .unwrap();
    let Poll::Ready(Some(response)) = poll_now(updates.next()) else {
        panic!("no assignments");
    };
    assert!(response.allowed_authorities.is_empty());
    assert_eq!(response.namespaces, request.namespaces);
}

#[test]
fn test_shard_assignment_dispatcher_busy_client_gets_latest_assignments() {
    let slot_assignments = SlotAssignments::new();
    update(&slot_assignments, single_shard_assignments("server1"));

    let mut updates = slot_assignments
        .register_for_updates(DEFAULT_NAMESPACE.as_bytes(), no_leader)
        .unwrap();
    let first = poll_now(updates.next());
    // Two updates arrive while the client is still busy sending the initial
    // assignments
    update(&slot_assignments, single_shard_assignments("server2"));
    update(&slot_assignments, single_shard_assignments("server3"));

    assert_eq!(
        first,
        Poll::Ready(Some(single_shard_assignments("server1")))
    );
    // The client is not cut off: once done with the initial assignments, it
    // sends the latest ones
    assert_eq!(
        poll_now(updates.next()),
        Poll::Ready(Some(single_shard_assignments("server3")))
    );
    assert!(poll_now(updates.next()).is_pending());
}

/// In a standalone server, an unknown namespace is refused before a missing
/// authority, as in Go.
#[test]
fn test_shard_assignment_dispatcher_register_for_updates_checks_the_namespace_first() {
    let slot_assignments = standalone(1, KeySortingType::UNKNOWN);
    let err = slot_assignments
        .register_for_updates(b"other", no_leader)
        .unwrap_err();
    assert_eq!(
        ProtocolError::from_status(&err),
        Some(ProtocolError::NamespaceNotFound)
    );
}

#[test]
fn test_shard_assignment_dispatcher_register_for_updates_returns_on_close() {
    let slot_assignments = SlotAssignments::new();
    update(&slot_assignments, single_shard_assignments("server1"));

    let mut updates = slot_assignments
        .register_for_updates(b"", no_leader)
        .unwrap();
    assert_eq!(
        poll_now(updates.next()),
        Poll::Ready(Some(single_shard_assignments("server1")))
    );

    let wakes = Arc::new(WakeCounter::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let mut next = pin!(updates.next());
    assert!(next.as_mut().poll(&mut cx).is_pending());

    slot_assignments.close();
    assert_eq!(wakes.count(), 1);
    assert_eq!(next.as_mut().poll(&mut cx), Poll::Ready(None));
}

/// A task that waits for a change is woken by a new version, and by the close.
#[test]
fn test_shard_assignment_dispatcher_changed() {
    let slot_assignments = SlotAssignments::new();
    let wakes = Arc::new(WakeCounter::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let first = || update(&slot_assignments, single_shard_assignments("server1"));
    let second = || update(&slot_assignments, single_shard_assignments("server2"));
    let close = || slot_assignments.close();
    let changes: [(&dyn Fn(), bool); 3] = [(&first, false), (&second, false), (&close, true)];
    for (change, closed) in changes {
        let before = wakes.count();
        let mut changed = pin!(slot_assignments.changed());
        assert!(changed.as_mut().poll(&mut cx).is_pending());
        change();
        assert_eq!(wakes.count(), before + 1);
        assert!(changed.as_mut().poll(&mut cx).is_ready());
        assert_eq!(slot_assignments.is_closed(), closed);
    }
}

/// Each task that waits for the close is woken by it, and one that comes later
/// doesn't wait.
#[test]
fn test_shard_assignment_dispatcher_closed() {
    let slot_assignments = SlotAssignments::new();
    let wakes = Arc::new(WakeCounter::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let (mut first, mut second) = (
        pin!(slot_assignments.closed()),
        pin!(slot_assignments.closed()),
    );
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    // A new version isn't the close
    update(&slot_assignments, single_shard_assignments("server1"));
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());

    let before = wakes.count();
    slot_assignments.close();
    assert_eq!(wakes.count(), before + 2);
    assert!(first.as_mut().poll(&mut cx).is_ready());
    assert!(second.as_mut().poll(&mut cx).is_ready());
    assert!(poll_now(slot_assignments.closed()).is_ready());
}

/// Dropping the slot_assignments closes it: the streams that wait end.
#[test]
fn test_shard_assignment_dispatcher_drop_ends_the_streams() {
    let slot_assignments = SlotAssignments::new();
    update(&slot_assignments, single_shard_assignments("server1"));
    let mut updates = slot_assignments
        .register_for_updates(b"", no_leader)
        .unwrap();
    assert!(poll_now(updates.next()).is_ready());

    let wakes = Arc::new(WakeCounter::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let mut next = pin!(updates.next());
    assert!(next.as_mut().poll(&mut cx).is_pending());

    drop(slot_assignments);
    assert_eq!(wakes.count(), 1);
    assert_eq!(next.as_mut().poll(&mut cx), Poll::Ready(None));
}

#[test]
fn test_shard_assignment_dispatcher_active_clients_metric() {
    const CLIENTS: usize = 1000;
    let active = || {
        let text = gather();
        assert!(
            text.contains("\n# TYPE oxia_server_shards_assignments_active_clients_count gauge\n")
        );
        text.lines()
            .find_map(|line| {
                line.strip_prefix("oxia_server_shards_assignments_active_clients_count{")
            })
            .and_then(|rest| rest.rsplit_once(' '))
            .map(|(_, value)| value.parse::<f64>().unwrap())
            .unwrap()
    };

    let slot_assignments = SlotAssignments::new();
    update(&slot_assignments, single_shard_assignments("server1"));
    let clients: Vec<_> = (0..CLIENTS)
        .map(|_| {
            slot_assignments
                .register_for_updates(b"", no_leader)
                .unwrap()
        })
        .collect();
    assert!(
        slot_assignments
            .register_for_updates(b"unknown", no_leader)
            .is_err()
    );
    assert!(active() >= CLIENTS as f64);

    drop(clients);
    assert!(active() < CLIENTS as f64);
}

/// A standalone server leads every shard, which its assignments name no
/// leader for: each client gets as the leader the authority it connected to.
#[test]
fn test_shard_assignment_dispatcher_standalone() {
    let slot_assignments = standalone(2, KeySortingType::NATURAL);
    assert!(slot_assignments.initialized());
    assert_eq!(slot_assignments.leader(0), None);
    assert_eq!(slot_assignments.leader(1), None);

    let mut updates = slot_assignments
        .register_for_updates(b"", || Ok(b"localhost:6648".to_vec()))
        .unwrap();
    let mut default = namespace(vec![
        shard_assignment(0, "localhost:6648", 0, 2147483647),
        shard_assignment(1, "localhost:6648", 2147483648, u32::MAX),
    ]);
    default.key_sorting = KeySorting::KEY_SORTING_NATURAL.into();
    let expected = assignments(vec![(DEFAULT_NAMESPACE, default)]);
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(expected)));

    // Another client gets its own authority
    let mut updates = slot_assignments
        .register_for_updates(b"", || Ok(b"127.0.0.1:6648".to_vec()))
        .unwrap();
    let Poll::Ready(Some(response)) = poll_now(updates.next()) else {
        panic!("no assignments");
    };
    let leaders: Vec<_> = response.namespaces[DEFAULT_NAMESPACE]
        .assignments
        .iter()
        .map(|assignment| assignment.leader.as_slice())
        .collect();
    assert_eq!(leaders, [b"127.0.0.1:6648", b"127.0.0.1:6648"]);
}

/// The leader of a standalone server fails the registration, which leaves no client.
#[test]
fn test_slot_assignments_register_for_updates_fails_with_the_leader() {
    let slot_assignments = standalone(1, KeySortingType::UNKNOWN);
    let refused = || Err(Status::internal("no leader"));
    let err = slot_assignments
        .register_for_updates(b"", refused)
        .unwrap_err();
    assert_eq!(err.message(), "no leader");
    assert!(slot_assignments.shared.clients.borrow().is_empty());
}

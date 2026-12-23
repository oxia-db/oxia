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
use std::rc::Rc;
use std::sync::Arc;
use std::task::Context;

use crate::authority::Problem;
use buffa::Message;
use oxia_metrics::gather;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;
use oxia_db::tests::{WakeCounter, poll_now};
use oxia_proto::io::oxia::proto::v1::{Int32HashRange, ShardAssignment, ShardKeyRouter};

/// The log of a new version shows the leaders of the shards, and the
/// authorities, in order and as text.
#[test]
fn test_assignments_debug() {
    let mut message = assignments(vec![
        (
            "ns",
            namespace(vec![
                shard_assignment(3, "s3:1", 0, 100),
                shard_assignment(2, "", 100, u32::MAX),
            ]),
        ),
        (DEFAULT_NAMESPACE, namespace(vec![])),
    ]);
    message.allowed_authorities = vec![b"b:1".to_vec(), b"a\xff:1".to_vec()];
    assert_eq!(
        format!("{:?}", Assignments::from(message)),
        r#"Assignments { leaders: {"default": {}, "ns": {2: "", 3: "s3:1"}}, allowed_authorities: {"a\\xff:1", "b:1"}, .. }"#
    );
}

#[test]
fn test_uninitialized_assignment_dispatcher() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    assert!(!dispatcher.initialized());
    let err = dispatcher
        .register_for_updates(DEFAULT_NAMESPACE.as_bytes(), None)
        .unwrap_err();
    assert_eq!(err, AssignmentError::NotInitialized);
    assert_eq!(err.to_string(), "oxia: server not initialized yet");
}

#[test]
fn test_shard_assignment_dispatcher_standalone_register_without_authority() {
    let dispatcher = standalone(vec![shard_assignment(0, "", 0, u32::MAX)]);

    // The standalone dispatcher sends the client's own authority as the leader,
    // so it rejects a client stream that carries no authority
    let err = dispatcher.register_for_updates(b"", None).unwrap_err();
    assert_eq!(
        err,
        AssignmentError::Authority(authority::AuthorityError::NotIdentified)
    );
    assert_eq!(err.to_string(), "oxia: authority not identified");
    assert_eq!(Status::from(err).code(), Code::Internal);

    // The rejected client must not stay registered
    assert!(dispatcher.shared.clients.borrow().is_empty());
}

#[test]
fn test_shard_assignment_dispatcher_initialized() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    assert!(!dispatcher.initialized());
    update(
        &dispatcher,
        assignments(vec![(
            DEFAULT_NAMESPACE,
            namespace(vec![
                shard_assignment(0, "server1", 0, 100),
                shard_assignment(1, "server2", 100, u32::MAX),
            ]),
        )]),
    );
    assert!(dispatcher.initialized());

    let updates = dispatcher
        .register_for_updates(DEFAULT_NAMESPACE.as_bytes(), None)
        .unwrap();
    assert_eq!(dispatcher.shared.clients.borrow().len(), 1);
    // The client goes away
    drop(updates);
    assert!(dispatcher.shared.clients.borrow().is_empty());
}

#[test]
fn test_shard_assignment_dispatcher_add_client() {
    let shard0_initial_assignment = shard_assignment(0, "server1", 0, 100);
    let shard1_initial_assignment = shard_assignment(1, "server2", 100, u32::MAX);
    let shard1_updated_assignment = shard_assignment(1, "server3", 100, u32::MAX);

    let dispatcher = ShardAssignmentsDispatcher::new();
    let request = assignments(vec![(
        DEFAULT_NAMESPACE,
        namespace(vec![
            shard0_initial_assignment.clone(),
            shard1_initial_assignment,
        ]),
    )]);
    update(&dispatcher, request.clone());

    // Should get the whole assignment as they arrived from controller
    let mut updates = dispatcher
        .register_for_updates(DEFAULT_NAMESPACE.as_bytes(), None)
        .unwrap();
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(request)));

    let request = assignments(vec![(
        DEFAULT_NAMESPACE,
        namespace(vec![shard0_initial_assignment, shard1_updated_assignment]),
    )]);
    update(&dispatcher, request.clone());

    // Should get the assignment update as they arrived from controller
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(request.clone())));
    drop(updates);

    // Should get the whole assignment with the update applied
    let mut updates = dispatcher
        .register_for_updates(DEFAULT_NAMESPACE.as_bytes(), None)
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
    let dispatcher = ShardAssignmentsDispatcher::new();
    update(
        &dispatcher,
        assignments(vec![
            ("default", default.clone()),
            ("test-ns-1", test_ns_1.clone()),
            ("test-ns-2", test_ns_2),
        ]),
    );

    let mut updates = dispatcher.register_for_updates(b"test-ns-1", None).unwrap();
    let expected = assignments(vec![("test-ns-1", test_ns_1)]);
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(expected)));

    // If namespace is not passed, it will use "default"
    let mut updates = dispatcher.register_for_updates(b"", None).unwrap();
    let expected = assignments(vec![("default", default)]);
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(expected)));

    // If the namespace is not valid, we'll get an error
    let err = dispatcher
        .register_for_updates(b"non-valid-namespace", None)
        .unwrap_err();
    assert_eq!(err, AssignmentError::NamespaceNotFound);
    assert_eq!(err.to_string(), "oxia: namespace not found");
    // As for one that is not UTF-8, which Go doesn't find either
    let err = dispatcher.register_for_updates(b"\xff", None).unwrap_err();
    assert_eq!(err, AssignmentError::NamespaceNotFound);
}

#[test]
fn test_shard_assignment_dispatcher_get_leader() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    update(
        &dispatcher,
        assignments(vec![(
            DEFAULT_NAMESPACE,
            namespace(vec![
                shard_assignment(0, "server1:6649", 0, 100),
                shard_assignment(1, "server2:6649", 100, u32::MAX),
            ]),
        )]),
    );

    assert_eq!(dispatcher.leader(0), Some(b"server1:6649".to_vec()));
    assert_eq!(dispatcher.leader(1), Some(b"server2:6649".to_vec()));
    assert_eq!(dispatcher.leader(999), None);

    // Update assignments - shard 1 moves to server3
    update(
        &dispatcher,
        assignments(vec![(
            DEFAULT_NAMESPACE,
            namespace(vec![
                shard_assignment(0, "server1:6649", 0, 100),
                shard_assignment(1, "server3:6649", 100, u32::MAX),
            ]),
        )]),
    );

    assert_eq!(dispatcher.leader(0), Some(b"server1:6649".to_vec()));
    assert_eq!(dispatcher.leader(1), Some(b"server3:6649".to_vec()));
}

#[test]
fn test_shard_assignment_dispatcher_has_authority() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    // Not before the assignments allow it
    assert!(!dispatcher.has_authority("server1:6648"));

    update(
        &dispatcher,
        assignments_with_authorities(
            "server1:6648",
            &["server1:6648", "server1:6649", "bootstrap:6648"],
        ),
    );

    assert!(dispatcher.has_authority("server1:6648"));
    assert!(dispatcher.has_authority("server1:6649"));
    assert!(dispatcher.has_authority("bootstrap:6648"));
    assert!(!dispatcher.has_authority("other:6648"));
}

/// A standalone server takes any authority: its assignments allow none.
#[test]
fn test_shard_assignment_dispatcher_has_authority_standalone() {
    let dispatcher = standalone(vec![shard_assignment(0, "", 0, u32::MAX)]);
    assert!(dispatcher.has_authority("other:6648"));
}

/// The checks that every public request makes allocate nothing.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_shard_assignment_dispatcher_has_authority_allocations() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    update(
        &dispatcher,
        assignments_with_authorities("server1:6648", &["server1:6648", "bootstrap:6648"]),
    );
    let (n, checks) = allocated_bytes(|| {
        (
            dispatcher.initialized(),
            dispatcher.has_authority("server1:6648"),
            dispatcher.has_authority("other:6648"),
        )
    });
    assert_eq!(checks, (true, true, false));
    assert_eq!(n, 0);
}

#[test]
fn test_shard_assignment_dispatcher_client_assignments_do_not_include_authorities() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    let request = assignments_with_authorities("server1:6648", &["server1:6648", "bootstrap:6648"]);
    update(&dispatcher, request.clone());

    let mut updates = dispatcher
        .register_for_updates(DEFAULT_NAMESPACE.as_bytes(), None)
        .unwrap();
    let Poll::Ready(Some(response)) = poll_now(updates.next()) else {
        panic!("no assignments");
    };
    assert!(response.allowed_authorities.is_empty());
    assert_eq!(response.namespaces, request.namespaces);
}

#[test]
fn test_shard_assignment_dispatcher_busy_client_gets_latest_assignments() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    update(&dispatcher, single_shard_assignments("server1"));

    let mut updates = dispatcher
        .register_for_updates(DEFAULT_NAMESPACE.as_bytes(), None)
        .unwrap();
    let first = poll_now(updates.next());
    // Two updates arrive while the client is still busy sending the initial
    // assignments
    update(&dispatcher, single_shard_assignments("server2"));
    update(&dispatcher, single_shard_assignments("server3"));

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

#[test]
fn test_shard_assignment_dispatcher_register_for_updates_invalid_authority() {
    let dispatcher = standalone(vec![shard_assignment(0, "", 0, u32::MAX)]);

    let err = dispatcher
        .register_for_updates(b"", Some("http://server1:6648"))
        .unwrap_err();
    let address = "http://server1:6648".to_owned();
    let problem = Problem::Scheme;
    assert_eq!(
        err,
        AssignmentError::Authority(authority::AuthorityError::Invalid { address, problem })
    );
    assert_eq!(
        err.to_string(),
        r#"oxia: invalid authority address: authority address "http://server1:6648" must not contain a scheme"#
    );
    assert_eq!(Status::from(err).code(), Code::InvalidArgument);
    assert!(dispatcher.shared.clients.borrow().is_empty());
}

/// In a standalone server, an unknown namespace is refused before a missing
/// authority, as in Go.
#[test]
fn test_shard_assignment_dispatcher_register_for_updates_checks_the_namespace_first() {
    let dispatcher = standalone(vec![shard_assignment(0, "", 0, u32::MAX)]);
    let err = dispatcher.register_for_updates(b"other", None).unwrap_err();
    assert_eq!(err, AssignmentError::NamespaceNotFound);
}

#[test]
fn test_shard_assignment_dispatcher_register_for_updates_returns_on_close() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    update(&dispatcher, single_shard_assignments("server1"));

    let mut updates = dispatcher.register_for_updates(b"", None).unwrap();
    assert_eq!(
        poll_now(updates.next()),
        Poll::Ready(Some(single_shard_assignments("server1")))
    );

    let wakes = Arc::new(WakeCounter::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let mut next = pin!(updates.next());
    assert!(next.as_mut().poll(&mut cx).is_pending());

    dispatcher.close();
    assert_eq!(wakes.count(), 1);
    assert_eq!(next.as_mut().poll(&mut cx), Poll::Ready(None));
}

/// A client that comes once the dispatcher is closed gets the assignments,
/// then its stream ends, as in Go, which sends them before it waits: an
/// update after the close doesn't reach it.
#[test]
fn test_client_updates_next_after_close() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    update(&dispatcher, single_shard_assignments("server1"));
    dispatcher.close();

    let mut updates = dispatcher.register_for_updates(b"", None).unwrap();
    assert_eq!(
        poll_now(updates.next()),
        Poll::Ready(Some(single_shard_assignments("server1")))
    );
    assert_eq!(poll_now(updates.next()), Poll::Ready(None));

    update(&dispatcher, single_shard_assignments("server2"));
    assert_eq!(poll_now(updates.next()), Poll::Ready(None));
}

/// A task that waits for a change is woken by a new version, and by the close.
#[test]
fn test_shard_assignment_dispatcher_changed() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    let wakes = Arc::new(WakeCounter::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let first = || update(&dispatcher, single_shard_assignments("server1"));
    let second = || update(&dispatcher, single_shard_assignments("server2"));
    let close = || dispatcher.close();
    let changes: [(&dyn Fn(), bool); 3] = [(&first, false), (&second, false), (&close, true)];
    for (change, closed) in changes {
        let before = wakes.count();
        let mut changed = pin!(dispatcher.changed());
        assert!(changed.as_mut().poll(&mut cx).is_pending());
        change();
        assert_eq!(wakes.count(), before + 1);
        assert!(changed.as_mut().poll(&mut cx).is_ready());
        assert_eq!(dispatcher.is_closed(), closed);
    }
}

/// Each task that waits for the close is woken by it, and one that comes later
/// doesn't wait.
#[test]
fn test_shard_assignment_dispatcher_closed() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    let wakes = Arc::new(WakeCounter::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let (mut first, mut second) = (pin!(dispatcher.closed()), pin!(dispatcher.closed()));
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    // A new version isn't the close
    update(&dispatcher, single_shard_assignments("server1"));
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());

    let before = wakes.count();
    dispatcher.close();
    assert_eq!(wakes.count(), before + 2);
    assert!(first.as_mut().poll(&mut cx).is_ready());
    assert!(second.as_mut().poll(&mut cx).is_ready());
    assert!(poll_now(dispatcher.closed()).is_ready());
}

/// Dropping the dispatcher closes it: the streams that wait end.
#[test]
fn test_shard_assignment_dispatcher_drop_ends_the_streams() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    update(&dispatcher, single_shard_assignments("server1"));
    let mut updates = dispatcher.register_for_updates(b"", None).unwrap();
    assert!(poll_now(updates.next()).is_ready());

    let wakes = Arc::new(WakeCounter::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let mut next = pin!(updates.next());
    assert!(next.as_mut().poll(&mut cx).is_pending());

    drop(dispatcher);
    assert_eq!(wakes.count(), 1);
    assert_eq!(next.as_mut().poll(&mut cx), Poll::Ready(None));
}

/// A stream that ends, as when a send to its client fails, leaves the
/// clients, and the others get the updates.
#[test]
fn test_client_updates_dropped_leaves_the_clients() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    update(&dispatcher, single_shard_assignments("server1"));
    let first = dispatcher.register_for_updates(b"", None).unwrap();
    let mut second = dispatcher.register_for_updates(b"", None).unwrap();
    assert_eq!(dispatcher.shared.clients.borrow().len(), 2);

    drop(first);
    let clients = dispatcher.shared.clients.borrow();
    assert_eq!(clients.len(), 1);
    assert!(Rc::ptr_eq(&clients[0], &second.slot));
    drop(clients);

    assert!(poll_now(second.next()).is_ready());
    let wakes = Arc::new(WakeCounter::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let mut next = pin!(second.next());
    assert!(next.as_mut().poll(&mut cx).is_pending());

    update(&dispatcher, single_shard_assignments("server2"));
    assert_eq!(wakes.count(), 1);
    assert_eq!(
        next.as_mut().poll(&mut cx),
        Poll::Ready(Some(single_shard_assignments("server2")))
    );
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

    let dispatcher = ShardAssignmentsDispatcher::new();
    update(&dispatcher, single_shard_assignments("server1"));
    let clients: Vec<_> = (0..CLIENTS)
        .map(|_| dispatcher.register_for_updates(b"", None).unwrap())
        .collect();
    assert!(dispatcher.register_for_updates(b"unknown", None).is_err());
    assert!(active() >= CLIENTS as f64);

    drop(clients);
    assert!(active() < CLIENTS as f64);
}

/// A client whose namespace a later version doesn't have any more gets
/// assignments without it, as from Go's filter, and its stream goes on.
#[test]
fn test_client_updates_next_without_the_namespace() {
    let dispatcher = ShardAssignmentsDispatcher::new();
    update(
        &dispatcher,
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
    let mut updates = dispatcher.register_for_updates(b"other", None).unwrap();
    assert!(poll_now(updates.next()).is_ready());

    update(&dispatcher, single_shard_assignments("server1"));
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

    let dispatcher = ShardAssignmentsDispatcher::new();
    update(&dispatcher, request);
    let mut updates = dispatcher.register_for_updates(b"", None).unwrap();
    let expected = assignments(vec![(DEFAULT_NAMESPACE, default)]);
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(expected)));
}

/// A standalone server leads every shard, which its assignments name no
/// leader for: each client gets as the leader the authority it connected to.
#[test]
fn test_shard_assignment_dispatcher_standalone() {
    let dispatcher = standalone(vec![
        shard_assignment(0, "", 0, 2147483647),
        shard_assignment(1, "", 2147483648, u32::MAX),
    ]);
    assert!(dispatcher.initialized());
    assert_eq!(dispatcher.leader(0), None);
    assert_eq!(dispatcher.leader(1), None);

    let mut updates = dispatcher
        .register_for_updates(b"", Some("localhost:6648"))
        .unwrap();
    let default = namespace(vec![
        shard_assignment(0, "localhost:6648", 0, 2147483647),
        shard_assignment(1, "localhost:6648", 2147483648, u32::MAX),
    ]);
    let expected = assignments(vec![(DEFAULT_NAMESPACE, default)]);
    assert_eq!(poll_now(updates.next()), Poll::Ready(Some(expected)));

    // Another client gets its own authority
    let mut updates = dispatcher
        .register_for_updates(b"", Some("127.0.0.1:6648"))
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

/// The copy of a standalone server, whose namespace `default` has the `shards`.
fn standalone(shards: Vec<ShardAssignment>) -> ShardAssignmentsDispatcher {
    let message = assignments(vec![(DEFAULT_NAMESPACE, namespace(shards))]);
    let dispatcher = ShardAssignmentsDispatcher::new();
    dispatcher.update(Rc::new(Assignments::standalone(message)));
    dispatcher
}

/// The assignments of one namespace, `default`, with one shard that `leader`
/// leads, as Go's `singleShardAssignments`.
fn single_shard_assignments(leader: &str) -> ShardAssignments {
    assignments(vec![(
        DEFAULT_NAMESPACE,
        namespace(vec![shard_assignment(0, leader, 0, u32::MAX)]),
    )])
}

/// The assignments of [`single_shard_assignments`], which allow the
/// authorities `allowed`.
fn assignments_with_authorities(leader: &str, allowed: &[&str]) -> ShardAssignments {
    ShardAssignments {
        allowed_authorities: allowed.iter().map(|a| a.as_bytes().to_vec()).collect(),
        ..single_shard_assignments(leader)
    }
}

/// The status of an error has the code and the reason of its protocol error,
/// or for the authority, Go's code with no reason.
#[test]
fn test_error_status() {
    for (error, protocol) in [
        (
            AssignmentError::NotInitialized,
            ProtocolError::NotInitialized,
        ),
        (
            AssignmentError::NamespaceNotFound,
            ProtocolError::NamespaceNotFound,
        ),
    ] {
        let status = Status::from(error.clone());
        assert_eq!(
            format!("{status:?}"),
            format!("{:?}", protocol.status(error.to_string(), None)),
            "{error}"
        );
        assert_eq!(ProtocolError::from_status(&status), Some(protocol));
    }

    let status = Status::from(AssignmentError::Authority(
        authority::AuthorityError::NotIdentified,
    ));
    assert_eq!(
        format!("{status:?}"),
        format!(
            "{:?}",
            Status::new(Code::Internal, "oxia: authority not identified")
        )
    );
    let invalid = authority::AuthorityError::Invalid {
        address: "h".to_owned(),
        problem: Problem::EmptyHost,
    };
    let status = Status::from(AssignmentError::Authority(invalid.clone()));
    assert_eq!(
        format!("{status:?}"),
        format!(
            "{:?}",
            Status::new(
                Code::InvalidArgument,
                format!("oxia: invalid authority address: {invalid}")
            )
        )
    );
    assert_eq!(ProtocolError::from_status(&status), None);
}

/// Applies `assignments` to `dispatcher`, as the version that the control
/// thread makes of them.
fn update(dispatcher: &ShardAssignmentsDispatcher, assignments: ShardAssignments) {
    dispatcher.update(Rc::new(assignments.into()));
}

/// The assignments of `namespaces`, by name.
fn assignments(namespaces: Vec<(&str, NamespaceShardsAssignment)>) -> ShardAssignments {
    ShardAssignments {
        namespaces: namespaces
            .into_iter()
            .map(|(name, namespace)| (name.to_owned(), namespace))
            .collect(),
        ..Default::default()
    }
}

/// A namespace of `assignments`, whose keys are routed by their hash.
fn namespace(assignments: Vec<ShardAssignment>) -> NamespaceShardsAssignment {
    NamespaceShardsAssignment {
        assignments,
        shard_key_router: ShardKeyRouter::XXHASH3.into(),
        ..Default::default()
    }
}

/// The shard `id`, that `leader` leads, with the hashes from `min` to `max`,
/// as Go's `newShardAssignment`.
fn shard_assignment(id: i64, leader: &str, min: u32, max: u32) -> ShardAssignment {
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
fn with_unknown_field<M: Message>(message: &M) -> M {
    let mut encoded = message.encode_to_vec();
    // The tag of the field 99, a varint, and its value, 1
    encoded.extend_from_slice(&[0x98, 0x06, 0x01]);
    M::decode_from_slice(&encoded).unwrap()
}

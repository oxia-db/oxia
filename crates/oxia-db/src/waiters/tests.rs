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

#![cfg_attr(not(test), allow(dead_code, unused_imports))]
// Test code, which the `test-util` feature builds outside `cfg(test)` too.
#![allow(
    clippy::must_use_candidate,
    clippy::unwrap_used,
    clippy::wildcard_imports
)]

use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use oxia_runtime::Simulation;

use super::*;
use crate::db::tests::poll_now;

/// A waiter gets the keys of its sequence, and only those, until it drops,
/// which removes it from the waiters of its sequence.
#[test]
fn test_sequences_wait_tracker() {
    let waiters = SequenceWaiters::default();
    let mut w1 = waiters.register(b"key-1");
    let mut w2 = waiters.register(b"key-2");
    assert_eq!(receive_now(&mut w1), Poll::Pending);
    assert_eq!(receive_now(&mut w2), Poll::Pending);

    waiters.updated(b"non-existing", b"non-existing-123");
    assert_eq!(receive_now(&mut w1), Poll::Pending);
    assert_eq!(receive_now(&mut w2), Poll::Pending);

    waiters.updated(b"key-1", b"key-1-123");
    assert_eq!(receive_now(&mut w1), received(b"key-1-123"));
    assert_eq!(receive_now(&mut w2), Poll::Pending);

    waiters.updated(b"key-2", b"key-2-456");
    assert_eq!(receive_now(&mut w1), Poll::Pending);
    assert_eq!(receive_now(&mut w2), received(b"key-2-456"));

    let mut w3 = waiters.register(b"key-1");
    waiters.updated(b"key-1", b"key-1-890");
    assert_eq!(receive_now(&mut w1), received(b"key-1-890"));
    assert_eq!(receive_now(&mut w3), received(b"key-1-890"));
    assert_eq!(receive_now(&mut w2), Poll::Pending);

    drop(w1);
    waiters.updated(b"key-1", b"key-1-234");
    assert_eq!(receive_now(&mut w3), received(b"key-1-234"));
    assert_eq!(receive_now(&mut w2), Poll::Pending);
    assert_eq!(receive_now(&mut w3), Poll::Pending);

    drop(w3);
    assert_eq!(sequences(&waiters), [b"key-2".to_vec()]);
    drop(w2);
    assert_eq!(sequences(&waiters), [] as [Vec<u8>; 0]);
}

/// A waiter that the database ended drops as any other: it was removed from
/// the waiters already.
#[test]
fn test_sequences_wait_tracker_multiple_close() {
    let waiters = SequenceWaiters::default();
    let mut waiter = waiters.register(b"key-1");
    drop(waiters);
    assert_eq!(receive_now(&mut waiter), Poll::Ready(None));
    drop(waiter);
}

/// The database ends the waiters in the order of the keys of their
/// sequences, then in the order they came, whatever the order the sequences
/// came in: a simulation, which runs one of the woken tasks that its seed
/// picks, runs the same at every run. Not in the Go tests.
#[test]
fn test_sequence_waiters_end_in_order() {
    // Enough sequences that the order of a hash would hardly be theirs
    let sequences = b"hcfadbgeca";
    let waiters = SequenceWaiters::default();
    let woken = Arc::new(Mutex::new(Vec::new()));
    let mut held = Vec::new();
    for (id, sequence) in sequences.iter().enumerate() {
        let mut waiter = waiters.register(std::slice::from_ref(sequence));
        let waker = Waker::from(Arc::new(Recorder {
            id,
            woken: Arc::clone(&woken),
        }));
        let mut cx = Context::from_waker(&waker);
        let poll = pin!(waiter.receive(&mut Vec::new())).poll(&mut cx);
        assert_eq!(poll, Poll::Pending);
        held.push(waiter);
    }
    drop(waiters);
    // A stable sort keeps the waiters of a sequence in the order they came
    let mut ids: Vec<_> = (0..sequences.len()).collect();
    ids.sort_by_key(|&id| sequences[id]);
    assert_eq!(*woken.lock().unwrap(), ids);
}

/// A waiter keeps only the last key that it didn't receive, and a task that
/// waits for a key wakes when a write gives one.
#[test]
fn test_sequence_waiter_receives_the_last_key() {
    let simulation = Simulation::new(1);
    let runtime = simulation.runtime();
    simulation.block_on(async {
        let waiters = SequenceWaiters::default();
        let mut waiter = waiters.register(b"a");
        waiters.updated(b"a", b"a-1");
        waiters.updated(b"a", b"a-2");
        assert_eq!(receive_now(&mut waiter), received(b"a-2"));

        let task = runtime.spawn(async move {
            let mut key = Vec::new();
            assert!(waiter.receive(&mut key).await);
            key
        });
        // The task waits for the key
        runtime.sleep(Duration::from_millis(1)).await;
        waiters.updated(b"a", b"a-5");
        assert_eq!(task.await, b"a-5");
    });
}

/// A waiter that the database ended still receives the key that it was
/// given, then ends.
#[test]
fn test_sequence_waiter_receives_its_key_once_ended() {
    let waiters = SequenceWaiters::default();
    let mut waiter = waiters.register(b"a");
    waiters.updated(b"a", b"a-1");
    drop(waiters);
    assert_eq!(receive_now(&mut waiter), received(b"a-1"));
    assert_eq!(receive_now(&mut waiter), Poll::Ready(None));
}

/// A task that waits on a waiter with no key wakes when the database ends
/// it. Not in the Go tests: there, a goroutine that waits on a channel wakes
/// as the channel closes.
#[test]
fn test_sequence_waiter_wakes_its_task_when_ended() {
    let simulation = Simulation::new(1);
    let runtime = simulation.runtime();
    simulation.block_on(async {
        let waiters = SequenceWaiters::default();
        let mut waiter = waiters.register(b"a");
        let task = runtime.spawn(async move { waiter.receive(&mut Vec::new()).await });
        runtime.sleep(Duration::from_millis(1)).await;
        drop(waiters);
        assert!(!task.await);
    });
}

/// A waiter whose sequence a write updates during the read of its last key
/// keeps the write's key: the read's is older. Without one, it gets the
/// read's.
#[test]
fn test_sequences_wait_tracker_add_sequence_waiter_keeps_newer_key() {
    let waiters = SequenceWaiters::default();
    let mut waiter = waiters.register(b"key");
    waiters.updated(b"key", b"key-2");
    waiter.offer_read(b"key-1");
    assert_eq!(receive_now(&mut waiter), received(b"key-2"));
    assert_eq!(receive_now(&mut waiter), Poll::Pending);

    let mut waiter = waiters.register(b"key");
    waiter.offer_read(b"key-1");
    assert_eq!(receive_now(&mut waiter), received(b"key-1"));
}

/// The keys that the puts of a write generate come out in their order, each
/// with its sequence, and none of the write before. Not in the Go tests: Go
/// makes a slice for each write.
#[test]
fn test_sequence_updates() {
    let mut updates = SequenceUpdates::default();
    updates.push(b"stale", b"stale-1");
    updates.clear();
    updates.push(b"a", b"a-1");
    updates.push(b"bb", b"bb-1");
    updates.push(b"a", b"a-2");
    let updates: Vec<_> = updates.iter().collect();
    assert_eq!(
        updates,
        [
            (b"a".as_slice(), b"a-1".as_slice()),
            (b"bb", b"bb-1"),
            (b"a", b"a-2"),
        ]
    );
}

/// Receives the key that `waiter` has, without waiting: `None` once the
/// database has ended it.
pub(crate) fn receive_now(waiter: &mut SequenceWaiter) -> Poll<Option<Vec<u8>>> {
    let mut key = Vec::new();
    poll_now(waiter.receive(&mut key)).map(|received| received.then_some(key))
}

/// What [`receive_now`] gives for `key`.
pub(crate) fn received(key: impl AsRef<[u8]>) -> Poll<Option<Vec<u8>>> {
    Poll::Ready(Some(key.as_ref().to_vec()))
}

/// The sequences that have waiters.
pub(crate) fn sequences(waiters: &SequenceWaiters) -> Vec<Vec<u8>> {
    waiters.waiters.borrow().keys().cloned().collect()
}

/// A waker that records its id in `woken` when it wakes.
struct Recorder {
    id: usize,
    woken: Arc<Mutex<Vec<usize>>>,
}

impl Wake for Recorder {
    fn wake(self: Arc<Self>) {
        self.woken.lock().unwrap().push(self.id);
    }
}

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

use std::task::Poll;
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

/// A waiter keeps only the last key that it didn't receive. Not in the Go
/// tests.
#[test]
fn test_sequence_waiter_receives_the_last_key() {
    let waiters = SequenceWaiters::default();
    let mut waiter = waiters.register(b"a");
    waiters.updated(b"a", b"a-1");
    waiters.updated(b"a", b"a-2");
    assert_eq!(receive_now(&mut waiter), received(b"a-2"));
    assert_eq!(receive_now(&mut waiter), Poll::Pending);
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

/// A task that waits for a key wakes when a write gives one, and when the
/// database ends its waiter, which still receives the key that it was given
/// first. Not in the Go tests: there, a goroutine that waits on a channel
/// wakes as the channel's writer writes or closes it.
#[test]
fn test_sequence_waiter_wakes_its_task() {
    let simulation = Simulation::new(1);
    let runtime = simulation.runtime();
    simulation.block_on(async {
        let waiters = SequenceWaiters::default();
        let mut waiter = waiters.register(b"a");
        let task = runtime.spawn(async move {
            let (mut keys, mut key) = (Vec::new(), Vec::new());
            while waiter.receive(&mut key).await {
                keys.push(key.clone());
            }
            keys
        });
        // The task waits for each key in turn
        runtime.sleep(Duration::from_millis(1)).await;
        waiters.updated(b"a", b"a-1");
        runtime.sleep(Duration::from_millis(1)).await;
        waiters.updated(b"a", b"a-2");
        drop(waiters);
        assert_eq!(task.await, [b"a-1".to_vec(), b"a-2".to_vec()]);
    });
}

/// A task that waits on a waiter with no key wakes when the database ends
/// it. Not in the Go tests, as above.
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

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
use std::sync::{Barrier, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

use compio::runtime::Runtime;

use super::*;

fn poll_now<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn a_watch_waits_for_the_next_version() {
    let (publisher, mut watch) = watch();
    assert!(poll_now(watch.next()).is_pending());
    publisher.publish("a");
    assert_eq!(poll_now(watch.next()), Poll::Ready("a"));
    assert!(poll_now(watch.next()).is_pending());
    // Not the same as another value: a version is new even if its value isn't
    publisher.publish("a");
    assert_eq!(poll_now(watch.next()), Poll::Ready("a"));
}

/// As for a client of the assignments that is still busy with the one before.
#[test]
fn a_watch_skips_the_versions_that_another_replaced() {
    let (publisher, mut watch) = watch();
    for version in 1..=3 {
        publisher.publish(version);
    }
    assert_eq!(poll_now(watch.next()), Poll::Ready(3));
    assert!(poll_now(watch.next()).is_pending());
}

#[test]
fn a_clone_goes_on_from_what_its_original_has_seen() {
    let (publisher, mut first) = watch();
    let mut late = first.clone();
    publisher.publish(1);
    assert_eq!(poll_now(first.next()), Poll::Ready(1));
    let mut second = first.clone();
    assert!(poll_now(second.next()).is_pending());
    // One that has seen nothing gets a version that came long before
    assert_eq!(poll_now(late.next()), Poll::Ready(1));
    publisher.publish(2);
    for watch in [&mut first, &mut second, &mut late] {
        assert_eq!(poll_now(watch.next()), Poll::Ready(2));
    }
}

/// So does one that the publisher makes, whenever it does. To ask whether there is a version takes none.
#[test]
fn a_watch_of_the_publisher_has_seen_nothing() {
    let (publisher, mut first) = watch();
    let mut before = publisher.watch();
    assert!(!before.has_version());
    publisher.publish(1);
    assert_eq!(poll_now(first.next()), Poll::Ready(1));
    let mut after = publisher.watch();
    for watch in [&mut before, &mut after] {
        assert!(watch.has_version());
        assert_eq!(poll_now(watch.next()), Poll::Ready(1));
        assert!(watch.has_version());
        assert!(poll_now(watch.next()).is_pending());
    }
}

/// The tasks that wait are woken by one version, in the order that they came, which isn't that
/// of their watches.
#[test]
fn a_version_wakes_the_tasks_in_the_order_that_they_came() {
    struct Woken(usize, Arc<Mutex<Vec<usize>>>);

    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.1.lock().unwrap().push(self.0);
        }
    }

    const TASKS: usize = 50;
    let (publisher, watch) = watch();
    let mut watches: Vec<_> = (0..TASKS).map(|_| watch.clone()).collect();
    let mut waiting: Vec<_> = watches
        .iter_mut()
        .map(|watch| Box::pin(watch.next()))
        .collect();
    // 7 and the number of the tasks have no divisor in common: each comes once
    let order: Vec<_> = (0..TASKS).map(|i| i * 7 % TASKS).collect();
    let woken = Arc::new(Mutex::new(Vec::new()));
    for &task in &order {
        let waker = Waker::from(Arc::new(Woken(task, Arc::clone(&woken))));
        let waits = waiting[task]
            .as_mut()
            .poll(&mut Context::from_waker(&waker));
        assert!(waits.is_pending());
    }
    publisher.publish("a");
    assert_eq!(*woken.lock().unwrap(), order);
    for next in waiting {
        assert_eq!(poll_now(next), Poll::Ready("a"));
    }
}

#[test]
fn a_wait_that_is_dropped_loses_nothing() {
    let (publisher, mut watch) = watch();
    {
        let mut next = pin!(watch.next());
        assert!(poll_now(next.as_mut()).is_pending());
        publisher.publish("a");
    }
    assert_eq!(poll_now(watch.next()), Poll::Ready("a"));
}

/// The last version is still there for those that haven't seen it, and nothing comes after.
#[test]
fn a_watch_waits_for_ever_once_its_publisher_is_gone() {
    let (publisher, mut watch) = watch();
    publisher.publish("a");
    drop(publisher);
    assert_eq!(poll_now(watch.next()), Poll::Ready("a"));
    assert!(poll_now(watch.next()).is_pending());
}

/// A version goes once another replaced it and no task has it any more.
#[test]
fn a_version_goes_with_the_last_that_has_it() {
    let (publisher, mut watch) = watch();
    let value = Arc::new("a");
    publisher.publish(Arc::clone(&value));
    let seen = poll_now(watch.next());
    assert_eq!(Arc::strong_count(&value), 3);
    publisher.publish(Arc::new("b"));
    assert_eq!(Arc::strong_count(&value), 2);
    drop(seen);
    assert_eq!(Arc::strong_count(&value), 1);
}

/// Each task sees the versions go up, whatever it misses, and gets the last.
#[test]
fn tasks_of_other_threads_watch_a_value() {
    const VERSIONS: usize = 10_000;
    let (publisher, watch) = watch();
    let watching = [(); 3].map(|()| {
        let mut watch = watch.clone();
        thread::spawn(move || {
            Runtime::new().unwrap().block_on(async move {
                let mut last = 0;
                while last < VERSIONS {
                    let version = watch.next().await;
                    assert!(version > last, "{version} after {last}");
                    last = version;
                }
                last
            })
        })
    });
    for version in 1..=VERSIONS {
        publisher.publish(version);
    }
    for watching in watching {
        assert_eq!(watching.join().unwrap(), VERSIONS);
    }
}

/// The versions of two threads get a number each, and the last of either is the latest.
#[test]
fn threads_publish_at_once() {
    const VERSIONS: u64 = 10_000;
    let (publisher, mut watch) = watch();
    let start = Barrier::new(2);
    thread::scope(|scope| {
        for publishing in 0..2 {
            let (publisher, start) = (&publisher, &start);
            scope.spawn(move || {
                start.wait();
                for version in 1..=VERSIONS {
                    publisher.publish((publishing, version));
                }
            });
        }
    });
    let Poll::Ready((_, last)) = poll_now(watch.next()) else {
        panic!("no version")
    };
    assert_eq!(last, VERSIONS);
    assert_eq!(watch.seen, 2 * VERSIONS);
}

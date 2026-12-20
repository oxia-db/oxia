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

use std::cell::RefCell;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Wake, Waker};
use std::thread;

#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;

use super::*;

/// A letter to a thread that has stopped is dropped.
#[test]
fn test_sender_send_to_an_inbox_that_is_gone() {
    let (sender, inbox) = inbox();
    drop(inbox);
    let letter = Arc::new(());
    sender.send(Arc::clone(&letter));
    assert_eq!(Arc::strong_count(&letter), 1);
}

/// A task that takes the letters one at a time gets them in the order that
/// they were sent in, then waits, until the last sender is gone.
#[test]
fn test_inbox_next() {
    let (sender, mut inbox) = inbox();
    let other = sender.clone();
    sender.send(1);
    other.send(2);
    drop(sender);
    let (count, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    for letter in [1, 2] {
        assert_eq!(pin!(inbox.next()).poll(&mut cx), Poll::Ready(Some(letter)));
    }
    assert_eq!(pin!(inbox.next()).poll(&mut cx), Poll::Pending);
    assert_eq!(count.load(Ordering::Relaxed), 0);
    other.send(3);
    drop(other);
    assert_eq!(count.load(Ordering::Relaxed), 1);
    assert_eq!(pin!(inbox.next()).poll(&mut cx), Poll::Ready(Some(3)));
    assert_eq!(pin!(inbox.next()).poll(&mut cx), Poll::Ready(None));
}

/// The letters come out in the order that they were sent in, and a burst of
/// them wakes the task of the inbox once.
#[test]
fn test_inbox_run_takes_a_burst_for_one_wake() {
    let (sender, inbox) = inbox();
    let other = sender.clone();
    let taken = RefCell::new(Vec::new());
    let mut run = pin!(inbox.run(|letter| taken.borrow_mut().push(letter)));
    let (count, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    for round in 1..=3 {
        assert_eq!(run.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(count.load(Ordering::Relaxed), round - 1);
        assert!(taken.borrow().is_empty());
        for letter in 0..10 {
            sender.send(letter);
            other.send(letter + 100);
        }
        assert_eq!(count.load(Ordering::Relaxed), round);
        assert_eq!(run.as_mut().poll(&mut cx), Poll::Pending);
        let expected: Vec<_> = (0..10).flat_map(|letter| [letter, letter + 100]).collect();
        assert_eq!(taken.take(), expected);
    }
}

/// However many letters come, and even if each brings another, the other
/// tasks of the core run after a batch.
#[test]
fn test_inbox_run_leaves_the_core_after_a_batch() {
    let (sender, inbox) = inbox();
    let taken = RefCell::new(0);
    sender.send(());
    let mut run = pin!(inbox.run(|()| {
        *taken.borrow_mut() += 1;
        sender.send(());
    }));
    let (count, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    for round in 1..=3 {
        assert_eq!(run.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(*taken.borrow(), round * BATCH);
        // It woke itself, for the letters left
        assert_eq!(count.load(Ordering::Relaxed), round);
    }
}

/// The task of an inbox ends with the last sender, after the letters left.
#[test]
fn test_inbox_run_ends_with_its_senders() {
    for left in [0, 1] {
        let (sender, inbox) = inbox();
        let other = sender.clone();
        let taken = RefCell::new(0);
        let mut run = pin!(inbox.run(|()| *taken.borrow_mut() += 1));
        let (count, waker) = counting_waker();
        let mut cx = Context::from_waker(&waker);
        drop(sender);
        assert_eq!(run.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(count.load(Ordering::Relaxed), 0);
        (0..left).for_each(|_| other.send(()));
        drop(other);
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(run.as_mut().poll(&mut cx), Poll::Ready(()));
        assert_eq!(*taken.borrow(), left);
    }
}

/// Two threads that answer each other's letters wake each other for each one,
/// whose runtimes of compio's wait in between.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_inbox_run_wakes_across_threads() {
    const LETTERS: u32 = 1000;
    let (to_echo, echo) = inbox();
    let (to_here, here) = inbox();
    let echo = thread::spawn(move || {
        let run = echo.run(move |letter| to_here.send(letter));
        compio::runtime::Runtime::new().unwrap().block_on(run);
    });
    let mut last = 0;
    to_echo.send(1);
    let mut to_echo = Some(to_echo);
    let run = here.run(|letter| {
        last = letter;
        if letter < LETTERS {
            to_echo.as_ref().unwrap().send(letter + 1);
        } else {
            // Ends the other thread, which ends this run
            to_echo = None;
        }
    });
    compio::runtime::Runtime::new().unwrap().block_on(run);
    echo.join().unwrap();
    assert_eq!(last, LETTERS);
}

/// Once a queue is warm, as many letters as two blocks hold don't allocate. A
/// longer queue allocates blocks of 32 letters, whose headers add less than the
/// letters themselves.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_inbox_allocations() {
    let (sender, inbox) = inbox();
    let mut run = pin!(inbox.run(|_: u64| {}));
    let mut cx = Context::from_waker(Waker::noop());
    let mut round = |letters: usize| {
        (0..letters).for_each(|_| sender.send(0));
        for _ in 0..=letters / BATCH {
            assert_eq!(run.as_mut().poll(&mut cx), Poll::Pending);
        }
    };
    (0..10).for_each(|_| round(64));
    let (n, ()) = allocated_bytes(|| (0..100).for_each(|_| round(64)));
    assert_eq!(n, 0);
    let (n, ()) = allocated_bytes(|| round(32_000));
    let letters = 32_000 * size_of::<u64>() as u64;
    assert!((letters..2 * letters).contains(&n), "{n}");
}

/// A waker that counts how many times it is woken.
fn counting_waker() -> (Arc<AtomicUsize>, Waker) {
    struct Counting(Arc<AtomicUsize>);
    impl Wake for Counting {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let count = Arc::new(AtomicUsize::new(0));
    let waker = Waker::from(Arc::new(Counting(Arc::clone(&count))));
    (count, waker)
}

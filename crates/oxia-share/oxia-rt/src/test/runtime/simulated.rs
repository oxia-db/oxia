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

//! The tests of the timers and tasks of a runtime on compio.

use std::cell::{Cell, RefCell};
#[cfg(not(target_env = "msvc"))]
use std::future::{self, Future};
#[cfg(not(target_env = "msvc"))]
use std::hint::black_box;
#[cfg(not(target_env = "msvc"))]
use std::pin::pin;
use std::rc::Rc;
#[cfg(not(target_env = "msvc"))]
use std::task::{Context, Poll, Waker};
use std::time::Duration;

#[cfg(not(target_env = "msvc"))]
use crate::allocation::allocated_bytes;
use crate::runtime::Runtime;
use crate::{Elapsed, Instant};

const TICK: Duration = Duration::from_millis(10);

#[test]
fn test_runtime_sleep_ends_in_deadline_order() {
    Runtime::block_on_compio(|rt| async move {
        let start = rt.now();
        let ended = Rc::new(RefCell::new(Vec::new()));
        let tasks = [3, 1, 2].map(|ticks| {
            let (rt, ended) = (rt.clone(), ended.clone());
            rt.clone().spawn(async move {
                rt.sleep(ticks * TICK).await;
                ended.borrow_mut().push((ticks, rt.now() - start));
            })
        });
        for task in tasks {
            task.await;
        }
        let ended = ended.take();
        assert_eq!(
            ended.iter().map(|&(ticks, _)| ticks).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        for (ticks, elapsed) in ended {
            assert_elapsed(elapsed, ticks * TICK);
        }
    })
    .expect("compio starts");
}

#[test]
fn test_runtime_sleep_until_a_past_instant_ends_at_once() {
    Runtime::block_on_compio(|rt| async move {
        rt.sleep(TICK).await;
        let now = rt.now();
        rt.sleep_until(Instant::default()).await;
        assert_elapsed(rt.now() - now, Duration::ZERO);
    })
    .expect("compio starts");
}

#[test]
fn test_runtime_timeout_ends_its_future_or_returns_its_output() {
    Runtime::block_on_compio(|rt| async move {
        let start = rt.now();
        assert_eq!(rt.timeout(TICK, rt.sleep(2 * TICK)).await, Err(Elapsed));
        let late = async {
            rt.sleep(TICK).await;
            7
        };
        assert_eq!(rt.timeout(2 * TICK, late).await, Ok(7));
        // Both timers wake the same task. A future done at the deadline wins.
        assert_eq!(rt.timeout(TICK, rt.sleep(TICK)).await, Ok(()));
        assert_elapsed(rt.now() - start, 3 * TICK);
    })
    .expect("compio starts");
}

#[test]
fn test_runtime_spawn_returns_the_output() {
    Runtime::block_on_compio(|rt| async move {
        assert_eq!(rt.spawn(async { 7 }).await, 7);
    })
    .expect("compio starts");
}

/// Reads the clocks, draws random numbers, clones the runtime and runs a timeout
/// whose future is ready at once, none of which allocates (D39).
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_runtime_does_not_allocate() {
    Runtime::block_on_compio(|rt| async move {
        let (allocated, poll) = allocated_bytes(|| {
            black_box((
                rt.now(),
                rt.system_time(),
                rt.random_u64(),
                rt.random_below(10),
            ));
            let rt = rt.clone();
            let mut timeout = pin!(rt.timeout(TICK, future::ready(7)));
            timeout
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
        });
        assert_eq!((allocated, poll), (0, Poll::Ready(Ok(7))));
    })
    .expect("compio starts");
}

/// A task holds its future once: those of a leader and of a follower take
/// thousands of bytes, and compio copies them several times.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_runtime_spawn_holds_the_future_once() {
    Runtime::block_on_compio(|rt| async move {
        let state = [7_u8; 1 << 13];
        let future = async move { state[0] };
        let size = size_of_val(&future) as u64;
        let (allocated, task) = allocated_bytes(|| rt.spawn(future));
        let expected = size..2 * size;
        assert!(expected.contains(&allocated), "{allocated} for {size}");
        assert_eq!(task.await, 7);
    })
    .expect("compio starts");
}

#[test]
fn test_join_handle_drop_cancels_and_detach_runs() {
    Runtime::block_on_compio(|rt| async move {
        let ran = Rc::new(Cell::new(0));
        let task = |n| {
            let ran = ran.clone();
            rt.spawn(async move {
                yield_now().await;
                ran.set(ran.get() + n);
            })
        };
        // Spawned first, so it would run before the detached one if its drop
        // didn't cancel it
        drop(task(1));
        task(10).detach();
        for _ in 0..1000 {
            if ran.get() != 0 {
                break;
            }
            yield_now().await;
        }
        for _ in 0..10 {
            yield_now().await;
        }
        assert_eq!(ran.get(), 10);
    })
    .expect("compio starts");
}

#[test]
#[should_panic(expected = "a task's panic")]
fn test_join_handle_resumes_a_task_panic() {
    Runtime::block_on_compio(|rt| async move {
        rt.spawn(async { panic!("a task's panic") }).await;
    })
    .expect("compio starts");
}

#[test]
fn test_join_handle_debug() {
    Runtime::block_on_compio(|rt: Runtime| async move {
        let task = rt.spawn(async {});
        assert_eq!(format!("{task:?}"), "JoinHandle { .. }");
    })
    .expect("compio starts");
}

/// Checks that `elapsed` is at least `expected`, on the clock of compio.
fn assert_elapsed(elapsed: Duration, expected: Duration) {
    assert!(elapsed >= expected, "{elapsed:?} < {expected:?}");
}

// Lets the other tasks of the core run once.
async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return std::task::Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    })
    .await;
}

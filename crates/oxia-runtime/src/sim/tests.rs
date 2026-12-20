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

use std::cell::{Cell, RefCell};
use std::future::{self, Future};
use std::panic::{self, AssertUnwindSafe};
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use super::Simulation;
use crate::{Elapsed, Instant, Runtime};

const SECOND: Duration = Duration::from_secs(1);

#[test]
fn test_simulation_runtime_draws_from_the_seed() {
    let draws = |seed| {
        let sim = Simulation::new(seed);
        let (a, b) = (sim.runtime(), sim.runtime());
        [a.random_u64(), b.random_u64(), a.random_below(100)]
    };
    assert_eq!(draws(1), draws(1));
    assert_ne!(draws(1), draws(2));
    let [a, b, _] = draws(1);
    assert_ne!(a, b, "each runtime has random numbers of its own");
}

#[test]
fn test_simulation_block_on_polls_tasks_in_the_order_of_the_seed() {
    assert_eq!(interleaving(1), interleaving(1));
    assert!((2..10).any(|seed| interleaving(seed) != interleaving(1)));
}

#[test]
fn test_simulation_block_on_ignores_a_late_wake_of_a_finished_task() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    let waker = Rc::new(RefCell::new(None));
    let task = {
        let waker = waker.clone();
        rt.spawn(future::poll_fn(move |cx| {
            *waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Ready(())
        }))
    };
    sim.block_on(task);
    waker.take().unwrap().wake();
    sim.block_on(rt.sleep(SECOND));
}

#[test]
fn test_simulation_block_on_panics_when_stuck() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    let start = sim.now();
    let stuck = panic::catch_unwind(AssertUnwindSafe(|| {
        sim.block_on(async {
            let _ = rt.timeout(SECOND, rt.sleep(5 * SECOND)).await;
            future::pending::<()>().await;
        })
    }));
    let payload = stuck.unwrap_err();
    let message = payload
        .downcast_ref::<&str>()
        .map(|message| message.to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_default();
    assert!(message.contains("the simulation is stuck"), "{message}");
    // The timeout dropped the sleep and its timer, so time didn't move on to it.
    assert_eq!(sim.now() - start, SECOND);
}

#[test]
#[should_panic(expected = "a task's panic")]
fn test_simulation_block_on_resumes_a_task_panic() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    rt.spawn(async { panic!("a task's panic") }).detach();
    sim.block_on(rt.sleep(SECOND));
}

#[test]
#[should_panic(expected = "can't be called from a future or a task that block_on runs")]
fn test_simulation_block_on_rejects_a_nested_call() {
    let sim = Simulation::new(1);
    sim.block_on(async { sim.block_on(future::ready(())) });
}

#[test]
fn test_simulation_block_on_runs_again_after_a_panic() {
    let sim = Simulation::new(1);
    let stuck = panic::catch_unwind(AssertUnwindSafe(|| sim.block_on(future::pending::<()>())));
    assert!(stuck.is_err());
    assert_eq!(sim.block_on(future::ready(7)), 7);
}

#[test]
fn test_simulation_debug() {
    let sim = Simulation::new(1);
    sim.block_on(sim.runtime().sleep(SECOND));
    assert_eq!(format!("{sim:?}"), "Simulation { now: Instant(1s), .. }");
}

#[test]
fn test_simulation_drop_drops_its_tasks() {
    struct Dropped(Rc<Cell<bool>>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    let dropped = Rc::new(Cell::new(false));
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    let guard = Dropped(dropped.clone());
    let task_rt = rt.clone();
    rt.spawn(async move {
        let _guard = guard;
        task_rt.sleep(SECOND).await;
        future::pending::<()>().await;
    })
    .detach();
    let waiting = rt.spawn(future::pending::<()>());
    sim.block_on(rt.sleep(2 * SECOND));
    assert!(!dropped.get());
    drop(sim);
    assert!(dropped.get());
    // A handle that outlives its simulation finds no task to cancel.
    drop(waiting);
}

#[test]
fn test_join_handle_drop_cancels_from_the_task_that_waits_for_it() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    let ran = Rc::new(Cell::new(false));
    let inner = {
        let (rt, ran) = (rt.clone(), ran.clone());
        rt.clone().spawn(async move {
            rt.sleep(2 * SECOND).await;
            ran.set(true);
        })
    };
    let outer = rt.spawn(rt.timeout(SECOND, inner));
    assert_eq!(sim.block_on(outer), Err(Elapsed));
    sim.block_on(rt.sleep(5 * SECOND));
    assert!(!ran.get(), "the timeout dropped the inner task's handle");
}

#[test]
fn test_join_handle_drop_by_its_own_task_ends_it_at_its_next_pause() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    let ran = Rc::new(Cell::new(false));
    let own_handle = Rc::new(RefCell::new(None));
    let task = {
        let (rt, ran, own_handle) = (rt.clone(), ran.clone(), own_handle.clone());
        rt.clone().spawn(async move {
            drop(own_handle.take());
            rt.sleep(SECOND).await;
            ran.set(true);
        })
    };
    *own_handle.borrow_mut() = Some(task);
    sim.block_on(rt.sleep(2 * SECOND));
    assert!(!ran.get());
}

#[test]
fn test_sleep_poll_wakes_the_task_that_polled_it_last() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    let mut sleep = Box::pin(rt.sleep(SECOND));
    // `block_on`'s future polls it first, then hands it to a task.
    sim.block_on(future::poll_fn(|cx| {
        assert!(sleep.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    }));
    sim.block_on(rt.spawn(sleep));
    assert_eq!(sim.now() - Instant::default(), SECOND);
}

#[test]
fn test_sleep_drop_wakes_no_one() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    let start = sim.now();
    sim.block_on(async {
        // Both timers start, due at once, and the second goes before then.
        let mut kept = pin!(rt.sleep(SECOND));
        let mut dropped = Box::pin(rt.sleep(SECOND));
        future::poll_fn(|cx| {
            assert!(kept.as_mut().poll(cx).is_pending());
            assert!(dropped.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(dropped);
        kept.await;
    });
    assert_eq!(sim.now() - start, SECOND);
}

#[test]
fn test_timers_remove_drops_the_deadlines_of_dropped_sleeps() {
    let sim = Simulation::new(1);
    let rt = sim.runtime();
    let start = sim.now();
    let deadlines = || sim.sim.0.timers.borrow().heap.len();
    sim.block_on(async {
        // A sleep due before the others, whose deadlines would stay behind its own.
        let mut kept = pin!(rt.sleep(SECOND));
        future::poll_fn(|cx| {
            assert!(kept.as_mut().poll(cx).is_pending());
            for _ in 0..1000 {
                let mut dropped = pin!(rt.sleep(2 * SECOND));
                assert!(dropped.as_mut().poll(cx).is_pending());
            }
            Poll::Ready(())
        })
        .await;
        assert!(deadlines() <= 2, "{} deadlines", deadlines());
        kept.await;
    });
    assert_eq!(sim.now() - start, SECOND);
}

#[test]
fn test_node_crash_ends_its_tasks_and_no_other() {
    let sim = Simulation::new(1);
    let node = sim.node();
    let (core_a, core_b) = (node.runtime(), node.runtime());
    let dropped = Rc::new(Cell::new(0));
    let steps = Rc::new(Cell::new(0));
    let ticking = |rt: Runtime, guard: Option<Dropped>| {
        let (steps, tick) = (steps.clone(), rt.clone());
        rt.spawn(async move {
            let _guard = guard;
            loop {
                tick.sleep(SECOND).await;
                steps.set(steps.get() + 1);
            }
        })
    };
    let inner = {
        let (rt, guard) = (core_b.clone(), Dropped(dropped.clone()));
        core_a.spawn(async move {
            let _guard = guard;
            rt.spawn(future::pending::<()>()).detach();
            future::pending::<()>().await;
        })
    };
    ticking(core_a.clone(), Some(Dropped(dropped.clone()))).detach();
    let waiting = ticking(core_b.clone(), Some(Dropped(dropped.clone())));
    let other = sim.node().runtime();
    let survivor = ticking(other.clone(), None);
    sim.block_on(other.sleep(SECOND + SECOND / 2));
    assert_eq!(steps.get(), 3);

    node.crash();
    assert_eq!(dropped.get(), 3);
    let after = Rc::new(Cell::new(false));
    let late = {
        let after = after.clone();
        core_a.spawn(async move { after.set(true) })
    };
    sim.block_on(other.sleep(5 * SECOND));
    assert_eq!(steps.get(), 3 + 5, "only the other node's task went on");
    assert!(!after.get(), "a crashed node runs no new task");
    drop((inner, waiting, late, survivor));
}

#[test]
fn test_node_crash_by_its_own_task_ends_it_at_its_next_pause() {
    let sim = Simulation::new(1);
    let node = Rc::new(sim.node());
    let rt = node.runtime();
    let ran = Rc::new(Cell::new(false));
    let task = {
        let (rt, ran, node) = (rt.clone(), ran.clone(), node.clone());
        rt.clone().spawn(async move {
            node.crash();
            rt.sleep(SECOND).await;
            ran.set(true);
        })
    };
    sim.block_on(sim.runtime().sleep(2 * SECOND));
    assert!(!ran.get());
    drop(task);
}

#[test]
fn test_node_debug() {
    let sim = Simulation::new(1);
    let node = sim.node();
    assert_eq!(format!("{node:?}"), "Node { id: 1, crashed: false }");
    node.crash();
    assert_eq!(format!("{node:?}"), "Node { id: 1, crashed: true }");
}

/// Returns pending once, so that other tasks can run.
fn yield_now() -> impl Future<Output = ()> {
    let mut yielded = false;
    future::poll_fn(move |cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
}

/// The order in which four tasks, each yielding between its three steps, take
/// them.
fn interleaving(seed: u64) -> Vec<u32> {
    let sim = Simulation::new(seed);
    let rt = sim.runtime();
    let steps = Rc::new(RefCell::new(Vec::new()));
    let tasks: Vec<_> = (0..4)
        .map(|task| {
            let steps = steps.clone();
            rt.spawn(async move {
                for step in 0..3 {
                    steps.borrow_mut().push(task * 10 + step);
                    yield_now().await;
                }
            })
        })
        .collect();
    sim.block_on(async {
        for task in tasks {
            task.await;
        }
    });
    steps.take()
}

struct Dropped(Rc<Cell<u32>>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

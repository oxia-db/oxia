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
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{fmt, mem};

use super::tasks::{MAIN, State, TaskId, TaskWake, Tasks};
use super::timers::Timers;
use crate::rng::Rng;
use crate::runtime::Runtime;
use crate::time::Instant;

/// One executor that runs the tasks of every core on the current thread, in virtual
/// time.
///
/// Among the tasks that can run, it polls the one that its seed picks. When none can,
/// it moves time to the earliest timer, and wakes the tasks that sleep until then.
/// So a run replays exactly from its seed, and simulated minutes pass as fast as the
/// tasks run.
pub struct Simulation {
    pub(super) sim: Handle,
}

/// What the runtimes of a simulation share.
#[derive(Clone)]
pub(crate) struct Handle(pub(super) Rc<Shared>, pub(super) NodeId);

pub(super) struct Shared {
    pub(super) now: Cell<Instant>,
    /// Whether each node has crashed, by its id. The runtimes of the simulation
    /// itself are node 0, which never crashes.
    pub(super) crashed: RefCell<Vec<bool>>,
    /// Picks the next task to poll, and seeds each runtime's random numbers.
    pub(super) rng: RefCell<Rng>,
    pub(super) tasks: RefCell<Tasks>,
    pub(super) timers: RefCell<Timers>,
    /// The tasks woken since they were last polled. A waker may move to another
    /// thread, hence the mutex, though a simulation uses only one.
    pub(super) woken: Arc<Mutex<Vec<TaskId>>>,
    /// Tells apart the futures of successive calls to `block_on`.
    blocks: Cell<u64>,
    /// Whether `block_on` runs. A nested call would take the outer one's wakes from
    /// `woken`, and the future or the task that they were for would never be polled
    /// again.
    blocking: Cell<bool>,
}

impl Simulation {
    /// A simulation whose every choice follows from `seed`.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        Simulation {
            sim: Handle(
                Rc::new(Shared {
                    now: Cell::default(),
                    crashed: RefCell::new(vec![false]),
                    rng: RefCell::new(Rng::new(seed)),
                    tasks: RefCell::default(),
                    timers: RefCell::default(),
                    woken: Arc::default(),
                    blocks: Cell::default(),
                    blocking: Cell::default(),
                }),
                NodeId(0),
            ),
        }
    }

    /// The runtime of one more core, with random numbers of its own.
    #[must_use]
    pub fn runtime(&self) -> Runtime {
        self.sim.runtime()
    }

    /// A node: a machine whose cores' runtimes come from [`Node::runtime`], and
    /// whose tasks [`Node::crash`] ends together.
    #[must_use]
    pub fn node(&self) -> Node {
        let mut crashed = self.sim.0.crashed.borrow_mut();
        crashed.push(false);
        Node {
            sim: Handle(Rc::clone(&self.sim.0), NodeId(crashed.len() - 1)),
        }
    }

    /// The simulated time.
    #[must_use]
    pub fn now(&self) -> Instant {
        self.sim.now()
    }

    /// Runs the simulation until `future` finishes, and returns its output.
    ///
    /// The tasks of every runtime run meanwhile. Those still unfinished when `future`
    /// finishes go on in the next call.
    ///
    /// # Panics
    ///
    /// With the panic of any task that panics. Also if no task can run and no timer
    /// is pending before `future` finishes: then the simulation is stuck. And if it is
    /// called from a future or a task that `block_on` runs.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        let shared = &self.sim.0;
        assert!(
            !shared.blocking.replace(true),
            "block_on can't be called from a future or a task that block_on runs"
        );
        let _blocking = Blocking(&shared.blocking);
        shared.blocks.set(shared.blocks.get() + 1);
        let main = TaskId {
            index: MAIN,
            generation: shared.blocks.get(),
        };
        let wake = Arc::new(TaskWake::new(main, &shared.woken));
        let waker = Waker::from(wake.clone());
        let mut future = pin!(future);
        wake.wake_by_ref();
        loop {
            let Some(id) = self.sim.next_woken() else {
                assert!(
                    self.sim.advance(),
                    "the simulation is stuck: no task can run, and no timer is pending"
                );
                continue;
            };
            if id != main {
                self.sim.poll(id);
                continue;
            }
            wake.queued.store(false, Ordering::Relaxed);
            if let Poll::Ready(output) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
                return output;
            }
        }
    }
}

impl fmt::Debug for Simulation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.sim.fmt(f)
    }
}

impl Drop for Simulation {
    fn drop(&mut self) {
        // Unfinished tasks hold runtimes, which hold the simulation: drop them, or
        // they and the simulation would keep each other alive.
        let tasks = mem::take(&mut *self.sim.0.tasks.borrow_mut());
        drop(tasks);
    }
}

/// A machine of a [`Simulation`], whose cores' runtimes crash together.
///
/// A crash ends every task that a runtime of the node spawned, detached or not,
/// and the tasks that those spawned, as the death of the process would: none of
/// them runs again, and nothing it spawns afterwards runs. What the machine kept
/// is what its disk kept, for another node to start from.
pub struct Node {
    sim: Handle,
}

impl Node {
    /// The runtime of one more core of the node, with random numbers of its own.
    #[must_use]
    pub fn runtime(&self) -> Runtime {
        self.sim.runtime()
    }

    /// Ends the node's tasks, at once: each is dropped where it last paused. A task
    /// of the node that calls it ends at its next pause.
    pub fn crash(&self) {
        let shared = &self.sim.0;
        shared.crashed.borrow_mut()[self.sim.1.0] = true;
        let ids: Vec<_> = {
            let tasks = shared.tasks.borrow();
            let slots = tasks.slots.iter().enumerate();
            slots
                .filter(|(_, slot)| slot.node == self.sim.1 && !matches!(slot.state, State::Free))
                .map(|(index, slot)| TaskId {
                    index,
                    generation: slot.generation,
                })
                .collect()
        };
        for id in ids {
            self.sim.cancel(id);
        }
    }
}

impl fmt::Debug for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Node")
            .field("id", &self.sim.1.0)
            .field("crashed", &self.sim.0.crashed.borrow()[self.sim.1.0])
            .finish()
    }
}

/// The id of a node, by the order of their creation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct NodeId(pub(super) usize);
/// Clears `blocking` when `block_on` returns or unwinds, so that a test that catches
/// its panic can run the simulation again.
struct Blocking<'a>(&'a Cell<bool>);

impl Drop for Blocking<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

/// The wall-clock time when every simulation starts: 2026-01-01, midnight UTC.
pub(crate) fn start_date() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_767_225_600)
}

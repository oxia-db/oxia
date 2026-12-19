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
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::future::Future;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{fmt, mem};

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
    sim: Handle,
}

/// What the runtimes of a simulation share.
#[derive(Clone)]
pub(crate) struct Handle(Rc<Shared>, NodeId);

struct Shared {
    now: Cell<Instant>,
    /// Whether each node has crashed, by its id. The runtimes of the simulation
    /// itself are node 0, which never crashes.
    crashed: RefCell<Vec<bool>>,
    /// Picks the next task to poll, and seeds each runtime's random numbers.
    rng: RefCell<Rng>,
    tasks: RefCell<Tasks>,
    timers: RefCell<Timers>,
    /// The tasks woken since they were last polled. A waker may move to another
    /// thread, hence the mutex, though a simulation uses only one.
    woken: Arc<Mutex<Vec<TaskId>>>,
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
struct NodeId(usize);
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

impl Handle {
    pub(crate) fn now(&self) -> Instant {
        self.0.now.get()
    }

    pub(crate) fn sleep_until(&self, deadline: Instant) -> Sleep {
        Sleep {
            sim: self.clone(),
            deadline,
            timer: None,
        }
    }

    pub(crate) fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let outcome = Rc::new(RefCell::new(Outcome {
            value: None,
            waker: None,
        }));
        let task_outcome = outcome.clone();
        let id = self.insert(Box::pin(async move {
            let value = future.await;
            let mut outcome = task_outcome.borrow_mut();
            outcome.value = Some(value);
            if let Some(waker) = outcome.waker.take() {
                waker.wake();
            }
        }));
        JoinHandle {
            sim: self.clone(),
            id,
            outcome,
            detached: false,
        }
    }

    fn runtime(&self) -> Runtime {
        let seed = self.0.rng.borrow_mut().next_u64();
        Runtime::simulated(self.clone(), Rng::new(seed))
    }

    /// Adds a task, ready to run, unless its node has crashed: then the task is
    /// dropped, and its id is of no task.
    fn insert(&self, future: Pin<Box<dyn Future<Output = ()>>>) -> TaskId {
        if self.0.crashed.borrow()[self.1.0] {
            return TaskId {
                index: MAIN,
                generation: 0,
            };
        }
        let mut tasks = self.0.tasks.borrow_mut();
        let index = match tasks.free.pop() {
            Some(index) => index,
            None => {
                tasks.slots.push(Slot::default());
                tasks.slots.len() - 1
            }
        };
        let slot = &mut tasks.slots[index];
        slot.generation += 1;
        slot.node = self.1;
        let id = TaskId {
            index,
            generation: slot.generation,
        };
        let wake = Arc::new(TaskWake::new(id, &self.0.woken));
        let waker = Waker::from(wake.clone());
        wake.wake_by_ref();
        slot.state = State::Idle(Task {
            future,
            wake,
            waker,
        });
        id
    }

    /// Takes one of the woken tasks, the one that the seed picks.
    fn next_woken(&self) -> Option<TaskId> {
        let mut woken = self
            .0
            .woken
            .lock()
            .expect("no task panics holding the woken tasks");
        if woken.is_empty() {
            return None;
        }
        let pick = self.0.rng.borrow_mut().below(woken.len() as u64) as usize;
        Some(woken.swap_remove(pick))
    }

    fn poll(&self, id: TaskId) {
        let Some(mut task) = self.start(id) else {
            return;
        };
        task.wake.queued.store(false, Ordering::Relaxed);
        let done = task
            .future
            .as_mut()
            .poll(&mut Context::from_waker(&task.waker))
            .is_ready();
        let mut tasks = self.0.tasks.borrow_mut();
        let slot = &mut tasks.slots[id.index];
        if done || matches!(slot.state, State::Running { cancelled: true }) {
            slot.state = State::Free;
            tasks.free.push(id.index);
            // Dropping a task can cancel others, which needs the borrow.
            drop(tasks);
            drop(task);
        } else {
            slot.state = State::Idle(task);
        }
    }

    /// Takes a task out of its slot to poll it, unless it is gone.
    fn start(&self, id: TaskId) -> Option<Task> {
        let mut tasks = self.0.tasks.borrow_mut();
        let slot = tasks
            .slots
            .get_mut(id.index)
            .filter(|slot| slot.generation == id.generation)?;
        match mem::replace(&mut slot.state, State::Running { cancelled: false }) {
            State::Idle(task) => Some(task),
            state => {
                slot.state = state;
                None
            }
        }
    }

    fn cancel(&self, id: TaskId) {
        let task = {
            let mut tasks = self.0.tasks.borrow_mut();
            let Some(slot) = tasks
                .slots
                .get_mut(id.index)
                .filter(|slot| slot.generation == id.generation)
            else {
                return;
            };
            match mem::take(&mut slot.state) {
                State::Idle(task) => {
                    tasks.free.push(id.index);
                    Some(task)
                }
                State::Running { .. } => {
                    slot.state = State::Running { cancelled: true };
                    None
                }
                State::Free => None,
            }
        };
        // Dropped after the borrow, as in `poll`.
        drop(task);
    }

    /// Moves time to the earliest timer, and wakes the tasks that sleep until then.
    /// Returns false if no timer is pending.
    fn advance(&self) -> bool {
        let mut timers = self.0.timers.borrow_mut();
        let Some(deadline) = timers.next_deadline() else {
            return false;
        };
        self.0.now.set(deadline);
        timers.fire(deadline);
        true
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Simulation")
            .field("now", &self.now())
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct Tasks {
    slots: Vec<Slot>,
    free: Vec<usize>,
}

#[derive(Default)]
struct Slot {
    /// Counts the tasks that have had the slot, so that a stale id finds none.
    generation: u64,
    /// The node of the runtime that spawned the task.
    node: NodeId,
    state: State,
}

#[derive(Default)]
enum State {
    #[default]
    Free,
    Idle(Task),
    /// Being polled. A task cancelled meanwhile is dropped after the poll.
    Running {
        cancelled: bool,
    },
}

struct Task {
    future: Pin<Box<dyn Future<Output = ()>>>,
    wake: Arc<TaskWake>,
    waker: Waker,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TaskId {
    index: usize,
    generation: u64,
}

/// The index of `block_on`'s future, which no slot holds.
const MAIN: usize = usize::MAX;

/// Queues a task when it is woken, once until it is polled.
struct TaskWake {
    id: TaskId,
    queued: AtomicBool,
    woken: Arc<Mutex<Vec<TaskId>>>,
}

impl TaskWake {
    fn new(id: TaskId, woken: &Arc<Mutex<Vec<TaskId>>>) -> Self {
        TaskWake {
            id,
            queued: AtomicBool::new(false),
            woken: woken.clone(),
        }
    }
}

impl Wake for TaskWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::Relaxed) {
            self.woken
                .lock()
                .expect("no task panics holding the woken tasks")
                .push(self.id);
        }
    }
}

/// A simulated task, as [`Runtime::spawn`] returns it. Dropping it cancels the task.
pub(crate) struct JoinHandle<T> {
    sim: Handle,
    id: TaskId,
    outcome: Rc<RefCell<Outcome<T>>>,
    detached: bool,
}

/// What a task leaves for its handle.
struct Outcome<T> {
    value: Option<T>,
    waker: Option<Waker>,
}

impl<T> JoinHandle<T> {
    pub(crate) fn detach(mut self) {
        self.detached = true;
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let mut outcome = self.outcome.borrow_mut();
        match outcome.value.take() {
            Some(value) => Poll::Ready(value),
            None => {
                outcome.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

impl<T> Drop for JoinHandle<T> {
    fn drop(&mut self) {
        if !self.detached {
            self.sim.cancel(self.id);
        }
    }
}

/// A simulated sleep. Its timer starts when it is first polled before its deadline.
pub(crate) struct Sleep {
    sim: Handle,
    deadline: Instant,
    timer: Option<TimerKey>,
}

impl Future for Sleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut timers = this.sim.0.timers.borrow_mut();
        if this.sim.now() >= this.deadline {
            if let Some(timer) = this.timer.take() {
                timers.remove(timer);
            }
            return Poll::Ready(());
        }
        match this.timer {
            Some(timer) => timers.set_waker(timer, cx.waker()),
            None => this.timer = Some(timers.insert(this.deadline, cx.waker().clone())),
        }
        Poll::Pending
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        if let Some(timer) = self.timer.take() {
            self.sim.0.timers.borrow_mut().remove(timer);
        }
    }
}

#[derive(Default)]
struct Timers {
    /// Deadlines, earliest first, and of equal ones the earliest started. A removed
    /// timer's deadline stays until it comes out, and is skipped then, or until the
    /// removed timers' outnumber the live ones', which takes them all out.
    heap: BinaryHeap<Reverse<(Instant, u64, TimerKey)>>,
    slots: Vec<TimerSlot>,
    free: Vec<usize>,
    started: u64,
}

#[derive(Default)]
struct TimerSlot {
    /// Counts the timers that have had the slot, so that a stale key finds none.
    generation: u64,
    live: bool,
    waker: Option<Waker>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct TimerKey {
    index: usize,
    generation: u64,
}

impl Timers {
    fn insert(&mut self, deadline: Instant, waker: Waker) -> TimerKey {
        let index = match self.free.pop() {
            Some(index) => index,
            None => {
                self.slots.push(TimerSlot::default());
                self.slots.len() - 1
            }
        };
        let slot = &mut self.slots[index];
        slot.generation += 1;
        slot.live = true;
        slot.waker = Some(waker);
        let key = TimerKey {
            index,
            generation: slot.generation,
        };
        self.started += 1;
        self.heap.push(Reverse((deadline, self.started, key)));
        key
    }

    // A sleep's key stays live until the sleep removes it, which it does once.

    fn set_waker(&mut self, key: TimerKey, waker: &Waker) {
        let slot = &mut self.slots[key.index];
        if !slot.waker.as_ref().is_some_and(|w| w.will_wake(waker)) {
            slot.waker = Some(waker.clone());
        }
    }

    fn remove(&mut self, key: TimerKey) {
        let slot = &mut self.slots[key.index];
        slot.live = false;
        slot.waker = None;
        self.free.push(key.index);
        // The deadlines of sleeps dropped before them, such as the timeouts of what
        // finished in time, would otherwise pile up behind a live one's until it came
        // out.
        let live = self.slots.len() - self.free.len();
        if self.heap.len() > 2 * live {
            let slots = &self.slots;
            self.heap
                .retain(|&Reverse((_, _, key))| slots[key.index].holds(key));
        }
    }

    /// The earliest deadline of a timer not removed.
    fn next_deadline(&mut self) -> Option<Instant> {
        while let Some(&Reverse((deadline, _, key))) = self.heap.peek() {
            if self.live(key).is_some() {
                return Some(deadline);
            }
            self.heap.pop();
        }
        None
    }

    /// Wakes the sleeps of every timer due by `now`.
    fn fire(&mut self, now: Instant) {
        while let Some(&Reverse((deadline, _, key))) = self.heap.peek() {
            if deadline > now {
                break;
            }
            self.heap.pop();
            if let Some(waker) = self.live(key).and_then(|slot| slot.waker.take()) {
                waker.wake();
            }
        }
    }

    fn live(&mut self, key: TimerKey) -> Option<&mut TimerSlot> {
        let slot = &mut self.slots[key.index];
        slot.holds(key).then_some(slot)
    }
}

impl TimerSlot {
    /// Whether the timer of `key` has the slot and isn't removed.
    fn holds(&self, key: TimerKey) -> bool {
        self.live && self.generation == key.generation
    }
}

#[cfg(test)]
mod tests;

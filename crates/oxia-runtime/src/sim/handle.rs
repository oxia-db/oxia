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
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Wake, Waker};
use std::{fmt, mem};

use super::simulation::Handle;
use super::tasks::{JoinHandle, MAIN, Outcome, Slot, State, Task, TaskId, TaskWake};
use super::timers::Sleep;
use crate::rng::Rng;
use crate::runtime::Runtime;
use crate::time::Instant;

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

    pub(super) fn runtime(&self) -> Runtime {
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
    pub(super) fn next_woken(&self) -> Option<TaskId> {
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

    pub(super) fn poll(&self, id: TaskId) {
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

    pub(super) fn cancel(&self, id: TaskId) {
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
    pub(super) fn advance(&self) -> bool {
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

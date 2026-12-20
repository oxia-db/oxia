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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use super::simulation::{Handle, NodeId};

#[derive(Default)]
pub(super) struct Tasks {
    pub(super) slots: Vec<Slot>,
    pub(super) free: Vec<usize>,
}

#[derive(Default)]
pub(super) struct Slot {
    /// Counts the tasks that have had the slot, so that a stale id finds none.
    pub(super) generation: u64,
    /// The node of the runtime that spawned the task.
    pub(super) node: NodeId,
    pub(super) state: State,
}

#[derive(Default)]
pub(super) enum State {
    #[default]
    Free,
    Idle(Task),
    /// Being polled. A task cancelled meanwhile is dropped after the poll.
    Running {
        cancelled: bool,
    },
}

pub(super) struct Task {
    pub(super) future: Pin<Box<dyn Future<Output = ()>>>,
    pub(super) wake: Arc<TaskWake>,
    pub(super) waker: Waker,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct TaskId {
    pub(super) index: usize,
    pub(super) generation: u64,
}

/// The index of `block_on`'s future, which no slot holds.
pub(super) const MAIN: usize = usize::MAX;

/// Queues a task when it is woken, once until it is polled.
pub(super) struct TaskWake {
    id: TaskId,
    pub(super) queued: AtomicBool,
    woken: Arc<Mutex<Vec<TaskId>>>,
}

impl TaskWake {
    pub(super) fn new(id: TaskId, woken: &Arc<Mutex<Vec<TaskId>>>) -> Self {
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
    pub(super) sim: Handle,
    pub(super) id: TaskId,
    pub(super) outcome: Rc<RefCell<Outcome<T>>>,
    pub(super) detached: bool,
}

/// What a task leaves for its handle.
pub(super) struct Outcome<T> {
    pub(super) value: Option<T>,
    pub(super) waker: Option<Waker>,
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

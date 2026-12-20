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

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use super::simulation::Handle;
use crate::time::Instant;

/// A simulated sleep. Its timer starts when it is first polled before its deadline.
pub(crate) struct Sleep {
    pub(super) sim: Handle,
    pub(super) deadline: Instant,
    pub(super) timer: Option<TimerKey>,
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
pub(super) struct Timers {
    /// Deadlines, earliest first, and of equal ones the earliest started. A removed
    /// timer's deadline stays until it comes out, and is skipped then, or until the
    /// removed timers' outnumber the live ones', which takes them all out.
    pub(super) heap: BinaryHeap<Reverse<(Instant, u64, TimerKey)>>,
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
pub(super) struct TimerKey {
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
    pub(super) fn next_deadline(&mut self) -> Option<Instant> {
        while let Some(&Reverse((deadline, _, key))) = self.heap.peek() {
            if self.live(key).is_some() {
                return Some(deadline);
            }
            self.heap.pop();
        }
        None
    }

    /// Wakes the sleeps of every timer due by `now`.
    pub(super) fn fire(&mut self, now: Instant) {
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

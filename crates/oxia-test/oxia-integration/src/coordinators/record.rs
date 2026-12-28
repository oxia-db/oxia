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

//! What the coordinators do: the record of their steps, and those that a test holds.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use oxia_proto::io::oxia::proto::v1::ClusterStatus;
use tokio::sync::Notify;

#[cfg(test)]
#[path = "../test/coordinators/record.rs"]
mod tests;

/// A step of a coordinator, seen from the outside: a store of the status, or a call to a data server for a
/// shard. A coordinator that dies between two of them leaves the work of the first one only.
#[derive(Clone, Copy, Debug)]
pub enum Step<'a> {
    /// It is about to store this status.
    Store(&'a ClusterStatus),
    /// This status is stored, which the coordinator hasn't heard yet.
    Stored(&'a ClusterStatus),
    /// It is about to make this call.
    Call(&'a Call),
    /// The data server did what this call asked for, which the coordinator hasn't heard yet.
    Answered(&'a Call),
}

/// A call of a coordinator to a data server, for a shard in a term.
#[derive(Clone, Debug)]
pub struct Call {
    /// The number of the coordinator.
    pub coordinator: usize,
    /// Which leadership of all those of the coordinators, in their order, the call is of.
    pub leadership: usize,
    /// What it asks for.
    pub method: Method,
    /// The name of the data server.
    pub data_server: String,
    /// The shard.
    pub shard: i64,
    /// The term.
    pub term: i64,
}

/// The method of a [`Call`].
#[allow(missing_docs, reason = "those of the service OxiaCoordination")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    NewTerm,
    BecomeLeader,
    AddFollower,
    DeleteShard,
    RemoveObserver,
    FreezeShard,
    /// It changes nothing, and isn't among the [recorded](super::Coordinators::calls) ones.
    GetStatus,
}

/// How a coordinator reaches what is outside of it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Link {
    #[default]
    Connected,
    /// It doesn't reach the documents, which it finds out by its own clock.
    CutOff,
    /// Nothing that it sends or gets goes through, and it doesn't find out.
    Paused,
    /// It reaches everything, and isn't told that it lost its leadership.
    Misled,
}

impl Link {
    pub(super) fn reaches_documents(self) -> bool {
        matches!(self, Link::Connected | Link::Misled)
    }
}

/// What the harness and the providers of the coordinators share. The simulation runs on one thread: its lock
/// is there only as the coordinator makes its providers with functions that can go to another one.
pub(super) struct Record {
    state: Mutex<State>,
    /// Wakes those that wait for a change of the state.
    changed: Notify,
}

#[derive(Default)]
pub(super) struct State {
    /// By the number of the coordinator.
    pub(super) links: Vec<Link>,
    /// Whether the configuration that is stored can't be read.
    pub(super) is_config_broken: bool,
    /// How many times a coordinator got the lease.
    pub(super) leases: usize,
    /// Every call that changes a shard, in the order in which they were made.
    pub(super) calls: Vec<Call>,
    /// Every status that was stored, in their order.
    pub(super) statuses: Vec<ClusterStatus>,
    leaderships: usize,
    holds: Vec<HeldStep>,
    last_hold: u64,
}

struct HeldStep {
    id: u64,
    coordinator: usize,
    at: Box<dyn Fn(Step<'_>) -> bool + Send>,
    is_reached: bool,
}

impl Record {
    pub(super) fn new(coordinators: usize) -> Arc<Self> {
        let state = State {
            links: vec![Link::default(); coordinators],
            ..State::default()
        };
        Arc::new(Record {
            state: Mutex::new(state),
            changed: Notify::new(),
        })
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Makes `change` on the state, and wakes those that wait for it.
    pub(super) fn change<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        let changed = change(&mut self.lock());
        self.changed.notify_waiters();
        changed
    }

    /// Waits until `done`.
    pub(super) async fn wait(&self, done: impl Fn(&State) -> bool) {
        loop {
            // It hears of every change from here on, before it waits too
            let changed = self.changed.notified();
            if done(&self.lock()) {
                return;
            }
            changed.await;
        }
    }

    /// The number of a leadership that begins.
    pub(super) fn start_leadership(&self) -> usize {
        self.change(|state| {
            state.leaderships += 1;
            state.leaderships
        })
    }

    /// Records a step of the coordinator `coordinator`, which waits here if a test [holds](Hold) it.
    pub(super) async fn step(&self, coordinator: usize, step: Step<'_>) {
        let held = self.change(|state| {
            match step {
                Step::Stored(status) => state.statuses.push(status.clone()),
                Step::Call(call) if call.method != Method::GetStatus => {
                    state.calls.push(call.clone());
                }
                _ => {}
            }
            let mut holds = state.holds.iter_mut();
            let hold = holds.find(|hold| {
                hold.coordinator == coordinator && !hold.is_reached && (hold.at)(step)
            })?;
            hold.is_reached = true;
            Some(hold.id)
        });
        if let Some(id) = held {
            self.wait(|state| state.holds.iter().all(|hold| hold.id != id))
                .await;
        }
    }
}

/// Holds the first step of a coordinator that a test looks for, from
/// [`Coordinators::hold`](super::Coordinators::hold). Dropped, it lets the coordinator go on.
#[must_use = "dropped, it holds nothing"]
pub struct Hold {
    record: Arc<Record>,
    id: u64,
}

impl Hold {
    pub(super) fn new(
        record: &Arc<Record>,
        coordinator: usize,
        at: impl Fn(Step<'_>) -> bool + Send + 'static,
    ) -> Self {
        let id = record.change(|state| {
            state.last_hold += 1;
            state.holds.push(HeldStep {
                id: state.last_hold,
                coordinator,
                at: Box::new(at),
                is_reached: false,
            });
            state.last_hold
        });
        Hold {
            record: Arc::clone(record),
            id,
        }
    }

    /// Waits until the coordinator is at the step, where it stays.
    ///
    /// # Errors
    ///
    /// It doesn't get there within `limit`.
    pub async fn reached(&self, limit: Duration) -> Result<(), String> {
        let reached = self.record.wait(|state| {
            let mut holds = state.holds.iter();
            holds.any(|hold| hold.id == self.id && hold.is_reached)
        });
        let reached = oxia_rt::timeout(limit, reached).await;
        reached.map_err(|_| format!("the coordinator doesn't get to the step within {limit:?}"))
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.record
            .change(|state| state.holds.retain(|hold| hold.id != self.id));
    }
}

impl fmt::Debug for Hold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Hold")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

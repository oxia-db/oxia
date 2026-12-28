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

//! The latest version of a value, for the tasks that watch it, whatever their threads.

use std::sync::Arc;

use arc_swap::ArcSwapOption;
use tokio::sync::Notify;

#[cfg(test)]
#[path = "test/watch.rs"]
mod tests;

/// What gives a value its versions, for those that [`Watch`] it.
#[derive(Debug)]
pub struct Publisher<T>(Arc<Latest<T>>);

/// The versions of a value, as a [`Publisher`] gives them: each call of [`next`](Self::next)
/// returns a later one, the last of those that came meanwhile.
///
/// A new version wakes the tasks that wait for it in the order that they came, so that a
/// simulation runs them in the same order at each run of a seed. tokio's `watch` keeps them in
/// several lists, and picks the list of each at random.
///
/// A clone has seen the versions that its original has, and goes on by itself. None takes a lock,
/// but a look at what all the threads share costs more than one at what a thread has alone: a
/// task that reads the value often keeps the version that it got last.
#[derive(Clone, Debug)]
pub struct Watch<T> {
    latest: Arc<Latest<T>>,
    /// The number of the version that it returned last: 0 before the first.
    seen: u64,
}

#[derive(Debug)]
struct Latest<T> {
    /// None before the first.
    version: ArcSwapOption<Version<T>>,
    /// Wakes the tasks that wait for the next.
    replaced: Notify,
}

#[derive(Debug)]
struct Version<T> {
    /// From 1.
    number: u64,
    value: T,
}

/// A value that has no version yet: what gives them, and a watch.
#[must_use]
pub fn watch<T>() -> (Publisher<T>, Watch<T>) {
    let publisher = Publisher(Arc::new(Latest {
        version: ArcSwapOption::empty(),
        replaced: Notify::new(),
    }));
    let watch = publisher.watch();
    (publisher, watch)
}

impl<T> Publisher<T> {
    /// A watch that has seen no version: the latest is its first, if there is one.
    #[must_use]
    pub fn watch(&self) -> Watch<T> {
        Watch {
            latest: Arc::clone(&self.0),
            seen: 0,
        }
    }
}

impl<T: Clone> Publisher<T> {
    /// Makes `value` the latest version, and wakes the tasks that wait for one. The versions of
    /// two threads that publish at once come one after the other.
    ///
    /// The version that it replaces is freed by the last that has it, on whichever thread.
    pub fn publish(&self, value: T) {
        // Again if another thread published meanwhile
        self.0.version.rcu(|latest| {
            let number = latest.as_ref().map_or(1, |version| version.number + 1);
            let value = value.clone();
            Some(Arc::new(Version { number, value }))
        });
        self.0.replaced.notify_waiters();
    }
}

impl<T> Watch<T> {
    /// Whether the value has a version, which this watch may have returned or not.
    #[must_use]
    pub fn has_version(&self) -> bool {
        self.latest.version.load().is_some()
    }
}

impl<T: Clone> Watch<T> {
    /// The latest version, once there is one that this watch hasn't returned: at once if it has
    /// come already, even before the watch was made. The versions that it replaced are skipped.
    ///
    /// It waits for ever once the publisher is gone: the value stays as it is, and a task that
    /// watches it ends with what it works for.
    ///
    /// Dropped while it waits, it loses nothing.
    pub async fn next(&mut self) -> T {
        loop {
            // It hears of every version from here on: none is lost between the look and the wait
            let replaced = self.latest.replaced.notified();
            if let Some(latest) = &*self.latest.version.load()
                && latest.number > self.seen
            {
                self.seen = latest.number;
                return latest.value.clone();
            }
            replaced.await;
        }
    }
}

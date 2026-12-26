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

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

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
/// A clone has seen the versions that its original has, and goes on by itself. All of them share
/// a lock: a task that reads the value often keeps the version that it got last.
#[derive(Clone, Debug)]
pub struct Watch<T> {
    latest: Arc<Latest<T>>,
    /// The number of the version that it returned last: 0 before the first.
    seen: u64,
}

#[derive(Debug)]
struct Latest<T> {
    /// None before the first.
    version: Mutex<Option<Version<T>>>,
    /// Wakes the tasks that wait for the next.
    replaced: Notify,
}

#[derive(Clone, Debug)]
struct Version<T> {
    /// From 1.
    number: u64,
    value: T,
}

/// A value that has no version yet: what gives them, and a watch.
#[must_use]
pub fn watch<T>() -> (Publisher<T>, Watch<T>) {
    let latest = Arc::new(Latest {
        version: Mutex::new(None),
        replaced: Notify::new(),
    });
    let watch = Watch {
        latest: Arc::clone(&latest),
        seen: 0,
    };
    (Publisher(latest), watch)
}

impl<T> Publisher<T> {
    /// Makes `value` the latest version, and wakes the tasks that wait for one.
    pub fn publish(&self, value: T) {
        let former = {
            let mut latest = self.0.lock();
            let number = latest.as_ref().map_or(1, |version| version.number + 1);
            latest.replace(Version { number, value })
        };
        // Freed without the lock
        drop(former);
        self.0.replaced.notify_waiters();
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
            let latest = self
                .latest
                .lock()
                .as_ref()
                .filter(|latest| latest.number > self.seen)
                .cloned();
            if let Some(Version { number, value }) = latest {
                self.seen = number;
                return value;
            }
            replaced.await;
        }
    }
}

impl<T> Latest<T> {
    fn lock(&self) -> MutexGuard<'_, Option<Version<T>>> {
        // Only the clone of a value runs under the lock, which changes nothing if it panics
        self.version.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

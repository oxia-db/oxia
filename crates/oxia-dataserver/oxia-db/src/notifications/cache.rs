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

//! The cache of the notification batches, as `notificationsCache` is in Go's
//! `notifications_cache.go`.

use std::collections::VecDeque;

use super::{MAX_READ_BATCHES, NotificationBatches};

/// The most batches that the cache keeps: those of the latest commits, for the
/// readers that keep up with them. Those further behind read from the store.
pub(super) const MAX_BATCHES: usize = 1024;
/// The most bytes of batches that the cache keeps.
const MAX_BYTES: usize = 1024 * 1024;

/// The latest notification batches, encoded, so that reading one costs
/// neither a scan nor a decode. It holds every batch from offset `from` on,
/// within [`MAX_BATCHES`] batches and [`MAX_BYTES`] bytes: to stay within
/// them, it drops the oldest batches, and `from` moves past them. Its buffers
/// grow up to those bounds, then are reused (D39).
#[derive(Debug)]
pub(super) struct Cache {
    /// The batches, the oldest first.
    batches: VecDeque<Cached>,
    /// The bytes of the batches, one after the other.
    bytes: VecDeque<u8>,
    /// The position of the first of `bytes` among all the bytes that the
    /// cache took, which places the bytes of a batch in `bytes`.
    base: usize,
    /// The offset from which the cache holds every batch.
    from: i64,
}

/// A batch in the cache.
#[derive(Debug)]
struct Cached {
    offset: i64,
    /// Where its bytes start, among all the bytes that the cache took.
    start: usize,
    len: usize,
    /// The number of notifications it carries.
    notifications: usize,
}

impl Cache {
    /// A cache that holds the batches from offset `from` on.
    pub(super) fn new(from: i64) -> Self {
        Cache {
            batches: VecDeque::new(),
            bytes: VecDeque::new(),
            base: 0,
            from,
        }
    }

    /// Caches `batch`, the bytes of the batch at `offset`, which follows the
    /// cached ones and carries `notifications` notifications. A batch larger
    /// than the cache is not kept: the cache starts after it.
    pub(super) fn add(&mut self, offset: i64, batch: &[u8], notifications: usize) {
        // Go adds the batch, then drops the oldest ones while there are too
        // many bytes: making room first keeps the same ones, without growing
        // past the bounds
        if self.batches.len() == MAX_BATCHES {
            self.drop_oldest();
        }
        while self.bytes.len() + batch.len() > MAX_BYTES {
            if !self.drop_oldest() {
                self.from = offset + 1;
                return;
            }
        }
        self.batches.push_back(Cached {
            offset,
            start: self.base + self.bytes.len(),
            len: batch.len(),
            notifications,
        });
        self.bytes.extend(batch);
    }

    /// Drops the oldest batch, and returns whether there was one.
    fn drop_oldest(&mut self) -> bool {
        let Some(oldest) = self.batches.pop_front() else {
            return false;
        };
        self.from = oldest.offset + 1;
        self.bytes.drain(..oldest.len);
        self.base += oldest.len;
        true
    }

    /// Drops the batches up to `offset`, included, as the retention deleted
    /// them.
    pub(super) fn drop_up_to(&mut self, offset: i64) {
        while self
            .batches
            .front()
            .is_some_and(|oldest| oldest.offset <= offset)
        {
            self.drop_oldest();
        }
    }

    /// Drops all the batches, and caches the ones from offset `from` on.
    pub(super) fn restart(&mut self, from: i64) {
        self.base += self.bytes.len();
        self.batches.clear();
        self.bytes.clear();
        self.from = from;
    }

    /// Reads into `out` the cached batches from offset `start` on, at most
    /// [`MAX_READ_BATCHES`], and returns whether the cache goes back to
    /// `start`: if it doesn't, it reads none.
    pub(super) fn read(&self, start: i64, out: &mut NotificationBatches) -> bool {
        if start < self.from {
            return false;
        }
        let first = self.batches.partition_point(|cached| cached.offset < start);
        for cached in self.batches.range(first..).take(MAX_READ_BATCHES) {
            let at = cached.start - self.base;
            out.push(
                cached.offset,
                self.bytes.range(at..at + cached.len).copied(),
                cached.notifications,
            );
        }
        true
    }
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/notifications/cache.rs"]
pub mod tests;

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

//! What a test and the calls pass each other.

use std::cell::RefCell;
use std::collections::VecDeque;

use tokio::sync::Semaphore;

/// Items that are taken in the order in which they came, by whoever has waited the longest.
#[derive(Debug)]
pub(super) struct Queue<T> {
    items: RefCell<VecDeque<T>>,
    /// A permit for each item that nobody takes yet.
    ready: Semaphore,
}

impl<T> Queue<T> {
    pub(super) fn new() -> Self {
        Queue {
            items: RefCell::default(),
            ready: Semaphore::new(0),
        }
    }

    pub(super) fn push(&self, item: T) {
        self.items.borrow_mut().push_back(item);
        self.ready.add_permits(1);
    }

    /// Waits for the next item. Dropped, it takes none.
    pub(super) async fn next(&self) -> T {
        let ready = self.ready.acquire().await;
        ready.expect("the queue never closes").forget();
        let item = self.items.borrow_mut().pop_front();
        item.expect("a permit has its item")
    }

    /// The next item, if there is one.
    pub(super) fn try_next(&self) -> Option<T> {
        self.ready.try_acquire().ok()?.forget();
        self.items.borrow_mut().pop_front()
    }

    /// Every item that there is.
    pub(super) fn take(&self) -> Vec<T> {
        std::iter::from_fn(|| self.try_next()).collect()
    }
}

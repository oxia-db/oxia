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

use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Wake, Waker};

use super::Closing;

/// The close of a server waits for each of its waiters that remains, and the
/// drop of the last one wakes it.
#[test]
fn test_closing_ended_waits_for_the_last_waiter() {
    let closing = Rc::new(Closing::default());
    let waiter = Closing::waiter(&closing);
    closing.close();
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let mut ended = pin!(closing.ended());
    assert!(ended.as_mut().poll(&mut cx).is_pending());
    drop(waiter);
    assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
    assert!(ended.as_mut().poll(&mut cx).is_ready());
}

/// Counts the wakes of a task.
#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

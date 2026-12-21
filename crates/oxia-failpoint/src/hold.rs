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

use std::future::{Future, pending, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use tokio::sync::watch;

/// The value of a failpoint that holds the code which reaches it until the test
/// releases it: the test waits until the code is [`reached`](Self::reached)
/// the point, does what must happen in between, and [`release`](Self::release)s
/// it. A clone is the same hold.
#[derive(Clone, Debug)]
pub struct Hold {
    // Owner: the test that made the hold and releases it. Borrowers: the code
    // at the point, which counts its arrivals and waits. One thread only.
    state: Rc<State>,
}

#[derive(Debug)]
struct State {
    reached: watch::Sender<u64>,
    released: watch::Sender<bool>,
}

impl Hold {
    /// A hold that nothing reached yet, and that holds until released.
    #[must_use]
    pub fn new() -> Self {
        Hold {
            state: Rc::new(State {
                reached: watch::Sender::new(0),
                released: watch::Sender::new(false),
            }),
        }
    }

    /// At the point: waits until the hold is released.
    pub async fn wait(&self) {
        self.wait_unless(pending::<()>()).await;
    }

    /// At the point: runs `future` until it finishes, or until the hold is
    /// released, whichever comes first: its output if it finished, `None`
    /// if the hold was released first (and `future` is dropped).
    pub async fn wait_unless<F: Future>(&self, future: F) -> Option<F::Output> {
        self.state.reached.send_modify(|reached| *reached += 1);
        let mut released = self.state.released.subscribe();
        let mut released = pin!(released.wait_for(|released| *released));
        let mut future = pin!(future);
        poll_fn(|cx| match future.as_mut().poll(cx) {
            Poll::Ready(output) => Poll::Ready(Some(output)),
            Poll::Pending => released.as_mut().poll(cx).map(|_| None),
        })
        .await
    }

    /// Waits until the code reached the point `times` times in all, held or
    /// not.
    pub async fn reached(&self, times: u64) {
        let mut reached = self.state.reached.subscribe();
        // The sender lives as long as `self`, so the wait can't fail
        let _ = reached.wait_for(|reached| *reached >= times).await;
    }

    /// Lets the code that waits at the point go on, and the code that reaches
    /// it later pass.
    pub fn release(&self) {
        self.state.released.send_replace(true);
    }
}

impl Default for Hold {
    fn default() -> Self {
        Hold::new()
    }
}

#[cfg(test)]
mod tests;

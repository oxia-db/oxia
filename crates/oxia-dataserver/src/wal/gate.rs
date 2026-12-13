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
use std::future::poll_fn;
use std::mem;
use std::task::{Poll, Waker};

#[derive(Debug, Default)]
pub(super) struct Gate {
    state: RefCell<State>,
}

#[derive(Debug, Default)]
struct State {
    shared: usize,
    exclusive: bool,
    waiting_exclusive: usize,
    waiters: Vec<Waker>,
}

impl Gate {
    pub(super) async fn shared(&self) -> Pass<'_> {
        poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            if state.exclusive || state.waiting_exclusive > 0 {
                state.waiters.push(cx.waker().clone());
                Poll::Pending
            } else {
                state.shared += 1;
                Poll::Ready(())
            }
        })
        .await;
        Pass {
            gate: self,
            exclusive: false,
        }
    }

    pub(super) async fn exclusive(&self) -> Pass<'_> {
        self.state.borrow_mut().waiting_exclusive += 1;
        let waiting = Waiting(self);
        poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            if state.exclusive || state.shared > 0 {
                state.waiters.push(cx.waker().clone());
                Poll::Pending
            } else {
                state.exclusive = true;
                Poll::Ready(())
            }
        })
        .await;
        drop(waiting);
        Pass {
            gate: self,
            exclusive: true,
        }
    }

    fn wake(&self) {
        let waiters = mem::take(&mut self.state.borrow_mut().waiters);
        waiters.into_iter().for_each(Waker::wake);
    }
}

pub(super) struct Pass<'a> {
    gate: &'a Gate,
    exclusive: bool,
}

impl Drop for Pass<'_> {
    fn drop(&mut self) {
        {
            let mut state = self.gate.state.borrow_mut();
            if self.exclusive {
                state.exclusive = false;
            } else {
                state.shared -= 1;
            }
        }
        self.gate.wake();
    }
}

struct Waiting<'a>(&'a Gate);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.state.borrow_mut().waiting_exclusive -= 1;
        self.0.wake();
    }
}

#[cfg(test)]
mod tests;

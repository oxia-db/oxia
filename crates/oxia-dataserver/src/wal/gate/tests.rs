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

use std::pin::pin;
use std::task::{Context, Poll, Waker};

use super::*;

fn poll<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn test_gate_shared_passes_together() {
    let gate = Gate::default();
    let a = pin!(gate.shared());
    let b = pin!(gate.shared());
    assert!(poll(a).is_ready());
    assert!(poll(b).is_ready());
}

#[test]
fn test_gate_exclusive_waits_for_shared() {
    let gate = Gate::default();
    let Poll::Ready(shared) = poll(pin!(gate.shared())) else {
        panic!("the gate is open");
    };
    let mut exclusive = pin!(gate.exclusive());
    assert!(poll(exclusive.as_mut()).is_pending());
    let mut later = pin!(gate.shared());
    assert!(poll(later.as_mut()).is_pending());

    drop(shared);
    let Poll::Ready(pass) = poll(exclusive) else {
        panic!("the shared pass is gone");
    };
    assert!(poll(later.as_mut()).is_pending());
    drop(pass);
    assert!(poll(later).is_ready());
}

#[test]
fn test_gate_exclusive_passes_one_at_a_time() {
    let gate = Gate::default();
    let Poll::Ready(first) = poll(pin!(gate.exclusive())) else {
        panic!("the gate is open");
    };
    let mut second = pin!(gate.exclusive());
    assert!(poll(second.as_mut()).is_pending());
    drop(first);
    assert!(poll(second).is_ready());
}

#[test]
fn test_gate_dropped_exclusive_wait_lets_shared_pass() {
    let gate = Gate::default();
    let Poll::Ready(shared) = poll(pin!(gate.shared())) else {
        panic!("the gate is open");
    };
    {
        let mut exclusive = pin!(gate.exclusive());
        assert!(poll(exclusive.as_mut()).is_pending());
        assert!(poll(pin!(gate.shared())).is_pending());
    }
    assert!(poll(pin!(gate.shared())).is_ready());
    drop(shared);
}

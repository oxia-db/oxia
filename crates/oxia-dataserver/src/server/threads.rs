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

use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;
use std::{io, thread};

use oxia_runtime::panic_message;

use super::error::ThreadError;

/// Starts a thread of the server, named `name`, which runs `run`.
pub(super) fn spawn(
    name: String,
    run: impl FnOnce() -> io::Result<()> + Send + 'static,
) -> thread::JoinHandle<io::Result<()>> {
    // As std's `thread::spawn`, and Go's runtime, which crashes when the
    // system can't start a thread
    thread::Builder::new()
        .name(name)
        .spawn(run)
        .expect("failed to spawn thread")
}

/// Waits for `thread` to end, and returns why it stopped, if it stopped
/// before the server closed.
pub(super) fn join(thread: thread::JoinHandle<io::Result<()>>) -> Result<(), ThreadError> {
    let name = thread.thread().name();
    let name = name
        .expect("checked: the threads of a server have a name")
        .to_owned();
    match thread.join() {
        Ok(ended) => ended.map_err(|source| ThreadError::Runtime {
            thread: name,
            source,
        }),
        Err(panic) => Err(ThreadError::Panicked {
            thread: name,
            message: panic_message(&*panic),
        }),
    }
}

/// Waits for the `threads` to end, and returns the first error of theirs, in
/// their order.
pub(super) fn join_all(
    threads: impl IntoIterator<Item = thread::JoinHandle<io::Result<()>>>,
) -> Result<(), ThreadError> {
    threads.into_iter().map(join).fold(Ok(()), Result::and)
}

/// Runs `a` and `b` together, until both have ended.
pub(super) async fn both(a: impl Future<Output = ()>, b: impl Future<Output = ()>) {
    let (mut a, mut b) = (pin!(a), pin!(b));
    let (mut a_ended, mut b_ended) = (false, false);
    poll_fn(|cx| {
        a_ended = a_ended || a.as_mut().poll(cx).is_ready();
        b_ended = b_ended || b.as_mut().poll(cx).is_ready();
        if a_ended && b_ended {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

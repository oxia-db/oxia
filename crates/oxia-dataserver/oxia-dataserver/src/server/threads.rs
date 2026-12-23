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
use std::thread;

use oxia_rt::panic_message;

use super::error::ThreadError;

/// Starts a thread of the server, named `name`, which runs `run`.
pub(super) fn spawn(
    name: String,
    run: impl FnOnce() -> Result<(), ThreadError> + Send + 'static,
) -> thread::JoinHandle<Result<(), ThreadError>> {
    // As std's `thread::spawn`, and Go's runtime, which crashes when the
    // system can't start a thread
    thread::Builder::new()
        .name(name)
        .spawn(run)
        .expect("failed to spawn thread")
}

/// Waits for `thread` to end, and returns why it stopped, if it stopped
/// before the server closed.
pub(super) fn join(thread: thread::JoinHandle<Result<(), ThreadError>>) -> Result<(), ThreadError> {
    let name = thread.thread().name();
    let name = name
        .expect("checked: the threads of a server have a name")
        .to_owned();
    thread.join().unwrap_or_else(|panic| {
        Err(ThreadError::Panicked {
            thread: name,
            message: panic_message(&*panic),
        })
    })
}

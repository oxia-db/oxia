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

//! What the tests of the crate share.

use std::cell::Cell;
use std::process::{Command, Output, Stdio};
use std::sync::{PoisonError, RwLock, RwLockReadGuard};

/// Taken to read by the tests that open a store on disk, and to write by the
/// start of a process.
///
/// roble locks a store with an open file description lock, which a child
/// shares from its fork until its exec closes the descriptor. A test that
/// closes a store and opens it again while another test starts a process
/// would then find it locked by the child.
pub static SPAWN: RwLock<()> = RwLock::new(());

thread_local! {
    static HELD: Cell<usize> = const { Cell::new(0) };
    static GUARD: Cell<Option<RwLockReadGuard<'static, ()>>> = const { Cell::new(None) };
}

/// Keeps the processes from starting while it lives. A thread takes the lock
/// once for all of its guards: taking it again could wait for a start that
/// waits for the thread.
#[derive(Debug)]
pub struct OnDisk(());

impl OnDisk {
    /// Takes the lock, unless the thread holds it already.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        if HELD.get() == 0 {
            let guard = SPAWN.read().unwrap_or_else(PoisonError::into_inner);
            GUARD.set(Some(guard));
        }
        HELD.set(HELD.get() + 1);
        OnDisk(())
    }
}

impl Drop for OnDisk {
    fn drop(&mut self) {
        HELD.set(HELD.get() - 1);
        if HELD.get() == 0 {
            GUARD.set(None);
        }
    }
}

/// Runs `command`, started once no test has a store on disk, and waits for
/// its output.
pub fn output(command: &mut Command) -> Output {
    assert_eq!(
        HELD.get(),
        0,
        "a test with a store on disk starts a process"
    );
    let child = {
        let _spawn = SPAWN.write().unwrap_or_else(PoisonError::into_inner);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the test starts the process")
    };
    child
        .wait_with_output()
        .expect("the test reads the output of the process")
}

/// Runs `run` with its logs written to nowhere, at the trace level, unless a
/// test already set where they go: their fields are evaluated, as in a server
/// that logs them.
pub fn logged<T>(run: impl FnOnce() -> T) -> T {
    if !tracing::dispatcher::get_default(|current| {
        current.is::<tracing::subscriber::NoSubscriber>()
    }) {
        return run();
    }
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(std::io::sink)
        .finish();
    tracing::subscriber::with_default(subscriber, run)
}

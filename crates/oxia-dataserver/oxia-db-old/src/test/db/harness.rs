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
use std::future::Future;
use std::io::Read;
use std::process::{Command, Output, Stdio};
use std::sync::{PoisonError, RwLock, RwLockReadGuard};
use std::thread;
use std::time::{Duration, Instant};

use oxia_rt::Runtime;
use tracing::subscriber::DefaultGuard;

use crate::tests::Logs;

/// Taken to read by the tests that open a store on disk, and to write by the
/// start of a process.
///
/// roble locks a store with an open file description lock, which a child
/// shares from its fork until its exec closes the descriptor. A test that
/// closes a store and opens it again while another test starts a process
/// would then find it locked by the child.
static SPAWN: RwLock<()> = RwLock::new(());

thread_local! {
    static HELD: Cell<usize> = const { Cell::new(0) };
    static GUARD: Cell<Option<RwLockReadGuard<'static, ()>>> = const { Cell::new(None) };
}

/// Keeps the processes from starting while it lives. A thread takes the lock
/// once for all of its guards: taking it again could wait for a start that
/// waits for the thread.
pub struct OnDisk(());

impl OnDisk {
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

/// How long a process of a test may run: far longer than any takes, so that one that hangs fails its
/// test.
const PROCESS_LIMIT: Duration = Duration::from_secs(120);

/// Runs `command`, started once no test has a store on disk, and waits for its output.
///
/// # Panics
///
/// If it still runs after [`PROCESS_LIMIT`]: it is killed, and the panic has its output.
pub fn output(command: &mut Command) -> Output {
    assert_eq!(
        HELD.get(),
        0,
        "a test with a store on disk starts a process"
    );
    let mut child = {
        let _spawn = SPAWN.write().unwrap_or_else(PoisonError::into_inner);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    // Read as they come: a process whose pipe is full waits
    let pipes: [Box<dyn Read + Send>; 2] = [
        Box::new(child.stdout.take().unwrap()),
        Box::new(child.stderr.take().unwrap()),
    ];
    let readers = pipes.map(|mut pipe| {
        thread::spawn(move || {
            let mut read = Vec::new();
            pipe.read_to_end(&mut read).unwrap();
            read
        })
    });
    let started = Instant::now();
    let mut ended = child.try_wait().unwrap();
    while ended.is_none() && started.elapsed() < PROCESS_LIMIT {
        thread::sleep(Duration::from_millis(10));
        ended = child.try_wait().unwrap();
    }
    if ended.is_none() {
        child.kill().unwrap();
    }
    let status = child.wait().unwrap();
    let [stdout, stderr] = readers.map(|reader| reader.join().unwrap());
    assert!(
        ended.is_some(),
        "the process still ran after {PROCESS_LIMIT:?}: {}{}",
        String::from_utf8_lossy(&stdout),
        String::from_utf8_lossy(&stderr)
    );
    Output {
        status,
        stdout,
        stderr,
    }
}

/// Runs `run` with its logs written to nowhere, at the trace level, unless a
/// test already set where they go: their fields are evaluated, as in a server
/// that logs them.
pub fn logged<T>(run: impl FnOnce() -> T) -> T {
    let _logged = log_to_nowhere();
    run()
}

/// Runs the async test `body` on compio, with its logs written to nowhere as
/// in [`logged`].
pub fn logged_test<F, Fut>(body: F)
where
    F: FnOnce(Runtime) -> Fut,
    Fut: Future<Output = ()>,
{
    logged(|| Runtime::block_on_compio(body).expect("compio starts"));
}

/// Writes the logs of this thread to nowhere, at the trace level, while the
/// guard lives, unless a test already set where they go.
fn log_to_nowhere() -> Option<DefaultGuard> {
    let unset = tracing::dispatcher::get_default(|current| {
        current.is::<tracing::subscriber::NoSubscriber>()
    });
    unset.then(|| {
        tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_writer(std::io::sink)
                .finish(),
        )
    })
}

/// The logs of this thread at `level` and above, kept while it lives. Made in
/// a test body, it keeps the logs of the body and of its tasks, which run on
/// the thread of the seed.
pub struct CapturedLogs {
    logs: Logs,
    _guard: DefaultGuard,
    _other: tracing::Dispatch,
}

impl CapturedLogs {
    pub fn new(level: tracing::Level) -> Self {
        let other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        let logs = Logs::default();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_max_level(level)
            .with_writer({
                let logs = logs.clone();
                move || logs.clone()
            })
            .finish();
        CapturedLogs {
            logs,
            _guard: tracing::subscriber::set_default(subscriber),
            _other: other,
        }
    }

    /// The lines kept so far that contain `pattern`, without their indent.
    pub fn lines(&self, pattern: &str) -> Vec<String> {
        self.logs
            .text()
            .lines()
            .filter(|line| line.contains(pattern))
            .map(|line| line.trim_start().to_owned())
            .collect()
    }
}

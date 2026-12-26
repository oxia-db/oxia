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

use std::future::Future;

use oxia_rt::Runtime;
use tracing::subscriber::DefaultGuard;

use crate::tests::Logs;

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

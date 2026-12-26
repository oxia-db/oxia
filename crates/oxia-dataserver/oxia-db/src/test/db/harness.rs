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

use tracing::subscriber::DefaultGuard;

/// Runs `run` with its logs written to nowhere, at the trace level, unless a
/// test already set where they go: their fields are evaluated, as in a server
/// that logs them.
pub fn logged<T>(run: impl FnOnce() -> T) -> T {
    let _logged = log_to_nowhere();
    run()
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

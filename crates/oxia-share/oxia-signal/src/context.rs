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

//! The context that the signals cancel, as Go's `signal.NotifyContext`.

use std::{io, thread};

use oxia_async::CancellationToken;
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::iterator::Signals;

#[cfg(test)]
#[path = "test/context.rs"]
mod tests;

/// A context that the first SIGINT or SIGTERM cancels.
///
/// The signals are caught from its return until the process exits, whether anyone waits for the
/// context or not: one that comes as a server starts is not missed, and those that follow the
/// first, as the server closes, don't kill the process.
///
/// # Errors
///
/// If the handlers can't be installed, or the thread that hears of the signals can't start.
pub fn notify_context() -> io::Result<CancellationToken> {
    // Its handlers only write to a pipe, which is safe whatever the thread that they interrupt does
    let mut caught = Signals::new([SIGINT, SIGTERM])?;
    let ctx = CancellationToken::new();
    let signalled = ctx.clone();
    thread::Builder::new()
        .name("oxia-signals".to_owned())
        .spawn(move || {
            // It goes on after the first: the handlers go with `caught`
            for _ in caught.forever() {
                signalled.cancel();
            }
        })?;
    Ok(ctx)
}

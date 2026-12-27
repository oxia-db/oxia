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

use std::io;
use std::os::unix::net::UnixStream as StdUnixStream;

use compio::io::AsyncRead;
use compio::net::UnixStream;
use oxia_async::{CancellationToken, Tasks};
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::low_level::pipe;

#[cfg(test)]
#[path = "test/context.rs"]
mod tests;

/// A context that the first SIGINT or SIGTERM cancels, by one of `tasks`, whose own context cancels
/// it too.
///
/// The signals are caught from its return until the process exits, whether anyone waits for the
/// context or not: one that comes as a server starts is not missed, and those that follow the
/// first, as the server closes, don't kill the process, even once `tasks` are closed.
///
/// # Errors
///
/// If the handlers can't be installed, or the socket that they write to can't be opened.
///
/// # Panics
///
/// Outside a runtime of compio.
pub fn notify_context(tasks: &Tasks) -> io::Result<CancellationToken> {
    let (caught, handlers) = StdUnixStream::pair()?;
    let mut caught = UnixStream::from_std(caught)?;
    // The handlers, which stay until the process exits, only write a byte to the socket, which is
    // safe whatever the thread that they interrupt does. They drop it if the socket is full, or if
    // nobody has its other end any more: Rust's runtime ignores SIGPIPE
    pipe::register(SIGINT, handlers.try_clone()?)?;
    pipe::register(SIGTERM, handlers)?;
    let ctx = tasks.ctx().child_token();
    let signalled = ctx.clone();
    tasks.spawn(async move {
        let first = caught.read(Vec::with_capacity(1));
        signalled.run_until_cancelled(first).await;
        // Also if the read fails: no signal would end the process from then on
        signalled.cancel();
    });
    Ok(ctx)
}

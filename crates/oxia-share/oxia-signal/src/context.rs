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

use compio::BufResult;
use compio::io::AsyncRead;
use compio::net::UnixStream;
use oxia_async::CancellationToken;
use oxia_rt::spawn;
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::low_level::pipe;

#[cfg(test)]
#[path = "test/context.rs"]
mod tests;

/// A context that the first SIGINT or SIGTERM cancels, by a task of the thread that calls it.
///
/// The signals are caught from its return until the process exits, whether anyone waits for the
/// context or not: one that comes as a server starts is not missed, and those that follow the
/// first, as the server closes, don't kill the process.
///
/// # Errors
///
/// If the handlers can't be installed, or the socket that they write to can't be opened.
///
/// # Panics
///
/// Outside a runtime of compio.
pub fn notify_context() -> io::Result<CancellationToken> {
    let (caught, handlers) = StdUnixStream::pair()?;
    let caught = UnixStream::from_std(caught)?;
    // The handlers, which stay until the process exits, only write a byte to the socket, which is
    // safe whatever the thread that they interrupt does. They drop it if the socket is full
    pipe::register(SIGINT, handlers.try_clone()?)?;
    pipe::register(SIGTERM, handlers)?;
    let ctx = CancellationToken::new();
    spawn(cancel_on_signals(caught, ctx.clone())).detach();
    Ok(ctx)
}

/// Cancels `ctx` at each byte that a handler writes to `caught`: the signals after the first are
/// read too, and change nothing.
async fn cancel_on_signals(mut caught: UnixStream, ctx: CancellationToken) {
    let mut buffer = Vec::with_capacity(16);
    loop {
        let BufResult(read, filled) = caught.read(buffer).await;
        // Also if the read fails: no signal would end the process from then on
        ctx.cancel();
        if !matches!(read, Ok(1..)) {
            return;
        }
        buffer = filled;
        buffer.clear();
    }
}

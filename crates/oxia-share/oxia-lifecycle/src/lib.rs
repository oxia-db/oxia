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

//! How the servers of Oxia start and close, the data server as the coordinator.

use std::error::Error;

/// The life of a server, which is made, in a context, before it starts.
///
/// The context comes from outside, such as from a signal, which ends the server. The server never
/// cancels it. Whoever runs the server waits for its [`bootstrap`](Self::bootstrap), which lasts as
/// long as the context, then closes it: `server.bootstrap().await?; server.close().await`.
///
/// A server that runs ends in two ways only: it is closed, or it panics.
#[allow(
    async_fn_in_trait,
    reason = "a server runs on the thread that started it: its futures are not sent"
)]
pub trait Lifecycle {
    /// Why the server doesn't start, or fails as it closes.
    type Error: Error;

    /// Starts the server, and returns once it has to end: its context was cancelled, as it started
    /// or once it ran. Its [`close`](Self::close) comes next.
    ///
    /// One that is called again on a server that runs only waits for its end, and on a server that
    /// has closed it returns at once.
    ///
    /// # Errors
    ///
    /// Why the server can't start. What it had started has then ended, and nothing is left behind,
    /// such as a port.
    ///
    /// # Panics
    ///
    /// If a server that has started fails: a part of it panicked, or can't go on.
    async fn bootstrap(&mut self) -> Result<(), Self::Error>;

    /// Closes the server in order, and returns once all that it runs has ended: nothing of it is left.
    /// One that never started, that failed to start, or that has closed already has nothing to close.
    /// It starts no more.
    ///
    /// # Errors
    ///
    /// Why a part of it failed in the middle of the close. It has ended all the same.
    async fn close(&mut self) -> Result<(), Self::Error>;
}

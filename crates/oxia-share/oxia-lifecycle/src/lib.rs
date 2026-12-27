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
/// Whoever runs it waits for the end of that context, which comes from outside, such as from a
/// signal, or from the server, once it fails. They close it then, which says why. The close cancels
/// the context too, for all that the server runs.
#[allow(
    async_fn_in_trait,
    reason = "a server runs on the thread that started it: its futures are not sent"
)]
pub trait Lifecycle {
    /// Why the server doesn't start, or failed.
    type Error: Error;

    /// Starts the server, and returns once it is ready, whatever its start waits for: at once if it
    /// runs already. One that has closed doesn't start again, as its context is cancelled.
    ///
    /// A start that is dropped before it returns leaves a server to close.
    ///
    /// # Errors
    ///
    /// Why it can't start, or that its context was cancelled before it was ready, which it doesn't
    /// wait past. What it had started has then ended, and nothing is left behind, such as a port.
    async fn bootstrap(&mut self) -> Result<(), Self::Error>;

    /// Cancels the context of the server, closes it in order, and returns once all that it runs has
    /// ended: nothing of it is left. One that never started, that failed to start, or that has
    /// closed already only has its context.
    ///
    /// # Errors
    ///
    /// Why it failed, before the close or in the middle of it. It has ended all the same.
    async fn close(&mut self) -> Result<(), Self::Error>;
}

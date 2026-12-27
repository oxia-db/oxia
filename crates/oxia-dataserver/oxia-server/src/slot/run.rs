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

//! How a call runs on a task of its slot, to its end, even once its client is gone.

use oxia_async::Tasks;
use oxia_error::{Code, Status};
use tokio::sync::oneshot;

#[cfg(test)]
#[path = "../test/slot/run.rs"]
mod tests;

/// Runs `change` on a task of its own, of the `tasks` of the slot, to its end,
/// even once the client is gone, and returns what it returns.
///
/// # Errors
///
/// Those of `change`.
pub(in crate::slot) async fn run_to_end<T: 'static>(
    tasks: &Tasks,
    change: impl Future<Output = Result<T, Status>> + 'static,
) -> Result<T, Status> {
    answer_of(run_apart(tasks, change).await)
}

/// Runs `handler` on a task of its own, to its end, and gives its answer.
///
/// It can outlive its call, so the slot waits for it among its `tasks`. It has no context, which
/// would cut it: it ends once its shard closes, and its call has ended.
pub(in crate::slot) fn run_apart<T: 'static>(
    tasks: &Tasks,
    handler: impl Future<Output = Result<T, Status>> + 'static,
) -> oneshot::Receiver<Result<T, Status>> {
    let (reply, answer) = oneshot::channel();
    tasks.spawn(async move {
        // The client may be gone
        let _ = reply.send(handler.await);
    });
    answer
}

/// The answer of a handler, or `Internal` if it panicked, which ends the
/// run of its slot too.
pub(in crate::slot) fn answer_of<T>(
    answer: Result<Result<T, Status>, oneshot::error::RecvError>,
) -> Result<T, Status> {
    let message = "the shard ended the call without a status";
    answer.unwrap_or_else(|_| Err(Status::new(Code::Internal, message)))
}

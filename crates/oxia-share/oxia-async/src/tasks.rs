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

//! The tasks of a component.

use std::future::Future;

use oxia_rt::Runtime;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

#[cfg(test)]
#[path = "test/tasks.rs"]
mod tests;

/// The tasks of one component. They share a context, and end together: every
/// component closes with [`close`](Self::close).
///
/// Cancelling asks a task to end, and never cuts it: a task waits for the context
/// wherever it waits for something that may not come, and nowhere else, so that it
/// ends where nothing is left half done.
///
/// Dropping it cancels the tasks too, but nothing waits for them.
#[derive(Debug)]
pub struct Tasks {
    runtime: Runtime,
    ctx: CancellationToken,
    tracker: TaskTracker,
}

impl Tasks {
    /// The tasks of a component, on `runtime`, none yet. `ctx` is a child of the
    /// context of whoever starts the component, which cancels it too.
    #[must_use]
    pub fn new(runtime: Runtime, ctx: CancellationToken) -> Self {
        Tasks {
            runtime,
            ctx,
            tracker: TaskTracker::new(),
        }
    }

    /// The context of the tasks.
    #[must_use]
    pub fn ctx(&self) -> &CancellationToken {
        &self.ctx
    }

    /// Starts `task`.
    pub fn spawn(&self, task: impl Future<Output = ()> + 'static) {
        self.runtime.spawn(self.tracker.track_future(task)).detach();
    }

    /// Whether every task has ended.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tracker.is_empty()
    }

    /// Cancels the context, and waits until every task has ended.
    pub async fn close(&self) {
        self.ctx.cancel();
        // The tracker waits for more tasks until it's closed
        self.tracker.close();
        self.tracker.wait().await;
    }
}

impl Drop for Tasks {
    fn drop(&mut self) {
        self.ctx.cancel();
    }
}

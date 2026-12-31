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

use std::future::{Future, poll_fn};
use std::pin::Pin;

use oxia_rt::spawn;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TrackedFuture;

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
    ctx: CancellationToken,
    tracker: TaskTracker,
}

impl Tasks {
    /// The tasks of a component, on the thread that starts them, none yet. `ctx` is a child of the
    /// context of whoever starts the component, which cancels it too.
    #[must_use]
    pub fn new(ctx: CancellationToken) -> Self {
        Tasks {
            ctx,
            tracker: TaskTracker::new(),
        }
    }

    /// The context of the tasks.
    #[must_use]
    pub fn ctx(&self) -> &CancellationToken {
        &self.ctx
    }

    /// Whether the context of the tasks has ended, so that they end: by [`close`](Self::close), or by
    /// the context of whoever started the component.
    #[must_use]
    pub fn is_closing(&self) -> bool {
        self.ctx.is_cancelled()
    }

    /// Starts `task`.
    pub fn spawn(&self, task: impl Future<Output = ()> + 'static) {
        spawn(self.tracker.track_future(task)).detach();
    }

    /// Starts `task` now, whether or not anything polls what this returns: its output, or `None` if it
    /// panicked.
    ///
    /// Dropping what this returns doesn't cut the task, and neither does the context, as with
    /// [`spawn`](Self::spawn): it is for what has to go on to its end once whoever waits for it is
    /// gone.
    pub fn run<T, F>(&self, task: F) -> impl Future<Output = Option<T>> + Unpin + use<T, F>
    where
        T: 'static,
        F: Future<Output = T> + 'static,
    {
        let (reply, mut output) = oneshot::channel();
        self.spawn(async move {
            // Whoever waits may be gone
            let _ = reply.send(task.await);
        });
        poll_fn(move |cx| Pin::new(&mut output).poll(cx).map(Result::ok))
    }

    /// `work`, which runs where it is awaited, on no task of its own. [`close`](Self::close) waits for
    /// it as for a task, from this call until what this returns is dropped. To await it does that as it
    /// ends, but not by reference: it then counts until its owner drops it.
    ///
    /// The context doesn't cut it, but to drop it does: whoever awaits it goes on to its end. It is boxed, as a task
    /// is, so that whoever awaits it needs no room for it.
    pub fn track<F: Future>(&self, work: F) -> TrackedFuture<Pin<Box<F>>> {
        self.tracker.track_future(Box::pin(work))
    }

    /// Cancels the context, and waits until every task and all the tracked work have ended.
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

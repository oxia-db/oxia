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

//! oxia-async: promises, and the tasks of a component.
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// The resolver was dropped: no one will produce the value.
#[derive(Debug, PartialEq)]
pub struct Broken;

/// A value that another task will produce.
pub struct Promise<T>(oneshot::Receiver<T>);
/// The side that produces it.
pub struct Resolver<T>(oneshot::Sender<T>);

pub fn promise<T>() -> (Resolver<T>, Promise<T>) {
    let (sender, receiver) = oneshot::channel();
    (Resolver(sender), Promise(receiver))
}
impl<T> Resolver<T> {
    /// Keeps the promise. Whoever waited may be gone.
    pub fn resolve(self, value: T) {
        let _ = self.0.send(value);
    }
}
impl<T> Future for Promise<T> {
    type Output = Result<T, Broken>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map_err(|_| Broken)
    }
}

/// The tasks of one component. They share a context, and end together: this is how
/// every component closes.
///
/// Cancelling asks a task to end, and never cuts it: the task waits for its context
/// wherever it waits for something that may not come, and nowhere else, so it ends
/// where nothing is left half done.
pub struct Tasks {
    ctx: CancellationToken,
    tracker: TaskTracker,
}
impl Tasks {
    /// `ctx` is a child of the context of whoever starts the component.
    pub fn new(ctx: CancellationToken) -> Self {
        Tasks {
            ctx,
            tracker: TaskTracker::new(),
        }
    }
    pub fn ctx(&self) -> &CancellationToken {
        &self.ctx
    }
    pub fn spawn(&self, task: impl Future<Output = ()> + 'static) {
        // On the server: runtime.spawn(..), as compio runs the tasks
        tokio::task::spawn_local(self.tracker.track_future(task));
    }
    /// Cancels the context, and waits until every task has ended. The tracker has to
    /// be closed too: it waits for more tasks otherwise.
    pub async fn close(&self) {
        self.ctx.cancel();
        self.tracker.close();
        self.tracker.wait().await;
    }
    pub fn running(&self) -> usize {
        self.tracker.len()
    }
}
impl Drop for Tasks {
    /// A component dropped without a close: its tasks still end, but nobody waits.
    fn drop(&mut self) {
        self.ctx.cancel();
    }
}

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

//! The promise of a value that another task will give.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::sync::oneshot;

#[cfg(test)]
#[path = "test/promise.rs"]
mod tests;

/// The resolver of a promise is gone: no one will give its value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the promise is broken: its resolver is gone")]
pub struct Broken;

/// A value that another task will give. Awaiting it returns the value, or
/// [`Broken`] once its [`Resolver`] is dropped without one: whoever waits for a
/// promise never waits for a task that ended.
#[derive(Debug)]
pub struct Promise<T>(oneshot::Receiver<T>);

/// The side that gives the value of a [`Promise`].
#[derive(Debug)]
pub struct Resolver<T>(oneshot::Sender<T>);

/// A promise, and what keeps it.
#[must_use]
pub fn promise<T>() -> (Resolver<T>, Promise<T>) {
    let (sender, receiver) = oneshot::channel();
    (Resolver(sender), Promise(receiver))
}

impl<T> Resolver<T> {
    /// Keeps the promise with `value`, unless whoever waited for it is gone.
    pub fn resolve(self, value: T) {
        let _ = self.try_resolve(value);
    }

    /// Keeps the promise with `value`.
    ///
    /// # Errors
    ///
    /// Gives `value` back if whoever waited for it is gone.
    pub fn try_resolve(self, value: T) -> Result<(), T> {
        self.0.send(value)
    }

    /// Waits until whoever waited for the promise is gone: it dropped it. What makes the value can
    /// stop then, as Go's work that ends with the context of its caller.
    pub async fn abandoned(&mut self) {
        self.0.closed().await;
    }
}

impl<T> Future for Promise<T> {
    type Output = Result<T, Broken>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map_err(|_| Broken)
    }
}

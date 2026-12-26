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

use std::any::Any;
use std::cell::{Cell, OnceCell};
use std::future::{Future, poll_fn};
#[cfg(any(test, feature = "test-util"))]
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::{Arc, OnceLock};
#[cfg(any(test, feature = "test-util"))]
use std::task::Waker;
use std::task::{Context, Poll};
use std::{fmt, mem, thread};

use compio::runtime::ResumeUnwind;
use tokio_util::sync::CancellationToken;

/// The panic of a task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskPanic {
    /// The name of the thread that ran the task, such as that of a slot.
    pub thread: String,
    /// Its message, as [`panic_message`] gives it.
    pub message: String,
}

/// The first panic of the tasks of the [`Runtime`]s that share it, on any threads.
pub type FirstPanic = Arc<OnceLock<TaskPanic>>;

/// What starts the tasks of a thread, and hears of the first that panics.
///
/// Only what starts tasks needs it: whoever runs the thread, such as a slot of the
/// data server, owns it, and hands it down to them. Cloning it is cheap, and the clones
/// share the record of the panics. It stays on its thread: it is neither `Send` nor
/// `Sync`.
#[derive(Clone, Debug)]
pub struct Runtime {
    panics: Rc<Panics>,
}

impl Runtime {
    /// The runtime of a thread that compio runs.
    ///
    /// Spawning panics on a thread that compio doesn't run. Only the handle of a
    /// task gets its panic: whoever starts one awaits it, or takes a runtime
    /// that [keeps](Self::new) it.
    #[must_use]
    pub fn compio() -> Self {
        Runtime {
            panics: Rc::default(),
        }
    }

    /// The runtime of a thread that compio runs, as [`compio`](Self::compio), in
    /// the context `ctx`: the first of its tasks that panics cancels it, once
    /// `panicked` has the panic, unless it had one of another runtime.
    #[must_use]
    pub fn new(ctx: CancellationToken, panicked: FirstPanic) -> Self {
        let panics = Panics {
            shared: Some((ctx, panicked)),
            ..Panics::default()
        };
        Runtime {
            panics: Rc::new(panics),
        }
    }

    /// Runs `main`, with a runtime of compio's, on a runtime of compio's that it
    /// starts on this thread, until `main` finishes, and returns its output: for the tests,
    /// which so end on the panic of any of their tasks. A binary has an async main.
    ///
    /// # Errors
    ///
    /// If compio can't start, such as when the process may open no more files.
    ///
    /// # Panics
    ///
    /// With the panic of `main`, or the message of the first task of the runtime
    /// that panics.
    /// Only then do the tasks of `main` and `main` itself end, unfinished.
    #[cfg(any(test, feature = "test-util"))]
    pub fn block_on_compio<F: Future>(main: impl FnOnce(Runtime) -> F) -> io::Result<F::Output> {
        let compio = compio::runtime::Runtime::new()?;
        let runtime = Self::compio();
        let panics = Rc::clone(&runtime.panics);
        let output = compio.block_on(async {
            let mut main = pin!(main(runtime));
            poll_fn(|cx| match panics.poll_first(cx) {
                Poll::Ready(()) => Poll::Ready(None),
                Poll::Pending => main.as_mut().poll(cx).map(Some),
            })
            .await
        });
        // It drops the tasks left, which it would leak if it were dropped while
        // the panic unwinds. One of them may have panicked in its last run, once
        // `main` had finished
        drop(compio);
        panics.resume();
        Ok(output.expect("checked: only a panic ends it before main"))
    }

    /// Starts `future` as a task of this thread.
    ///
    /// If the task panics, its handle resumes the panic, and the runtime
    /// [keeps](Self::new) it.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        JoinHandle(compio::runtime::spawn(recorded(
            Rc::clone(&self.panics),
            future,
        )))
    }
}

/// `future`, whose panic `panics` records before it goes on to compio's
/// executor, which keeps it for the task's handle.
async fn recorded<F: Future>(panics: Rc<Panics>, future: F) -> F::Output {
    let mut future = pin!(future);
    poll_fn(|cx| {
        catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))).unwrap_or_else(|panic| {
            panics.record(&*panic);
            resume_unwind(panic)
        })
    })
    .await
}

/// The first panic of the tasks of a runtime of compio's, which its executor
/// keeps from the thread.
#[derive(Default)]
struct Panics {
    /// The message of the first task that panicked.
    first: OnceCell<String>,
    /// The run of `block_on_compio`, to wake at the first panic.
    #[cfg(any(test, feature = "test-util"))]
    waiter: Cell<Option<Waker>>,
    /// What the first panic cancels, once the other keeps it, if anything.
    shared: Option<(CancellationToken, FirstPanic)>,
}

impl Panics {
    fn record(&self, panic: &(dyn Any + Send)) {
        if self.first.set(panic_message(panic)).is_err() {
            return;
        }
        #[cfg(any(test, feature = "test-util"))]
        if let Some(waiter) = self.waiter.take() {
            waiter.wake();
        }
        if let Some((ctx, panicked)) = &self.shared {
            let thread = thread::current().name().unwrap_or_default().to_owned();
            let message = panic_message(panic);
            // Another runtime may have one already, the first
            let _ = panicked.set(TaskPanic { thread, message });
            ctx.cancel();
        }
    }

    /// Ready once a task has panicked.
    #[cfg(any(test, feature = "test-util"))]
    fn poll_first(&self, cx: &mut Context<'_>) -> Poll<()> {
        if self.first.get().is_some() {
            return Poll::Ready(());
        }
        self.waiter.set(Some(cx.waker().clone()));
        Poll::Pending
    }

    /// Panics with the message of the first task that panicked, if one has.
    #[cfg(any(test, feature = "test-util"))]
    fn resume(&self) {
        if let Some(message) = self.first.get() {
            resume_unwind(Box::new(message.clone()));
        }
    }
}

impl fmt::Debug for Panics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Panics")
            .field("first", &self.first.get())
            .finish_non_exhaustive()
    }
}

/// The message of a panic's payload, as std's hook prints it: the text that
/// `panic!` gave, or `Box<dyn Any>` for another payload.
pub fn panic_message(panic: &(dyn Any + Send)) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "Box<dyn Any>".to_owned()
    }
}

/// A task that [`Runtime::spawn`] started. Awaiting it returns the task's output,
/// and resumes its panic if it panicked.
///
/// Dropping it cancels the task, as compio does. [`JoinHandle::detach`] lets the
/// task run on its own instead.
pub struct JoinHandle<T>(compio::runtime::JoinHandle<T>);

impl<T> JoinHandle<T> {
    /// Lets the task run to its end, with no one waiting for it.
    pub fn detach(self) {
        self.0.detach();
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        Pin::new(&mut self.get_mut().0).poll(cx).map(|result| {
            result
                .resume_unwind()
                .expect("only dropping its handle cancels a task")
        })
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle").finish_non_exhaustive()
    }
}

/// Gives way to the other tasks of the thread, which run once each before it returns: for a task that
/// has much to do in a row, as nothing else of the thread runs until it waits.
pub async fn yield_now() {
    let mut has_yielded = false;
    poll_fn(|cx| {
        if mem::replace(&mut has_yielded, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

#[cfg(test)]
#[path = "test/runtime.rs"]
mod tests;

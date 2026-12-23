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
use std::cell::{Cell, OnceCell, RefCell};
use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, SystemTime};
use std::{fmt, io};

use compio::runtime::ResumeUnwind;

use crate::rng::Rng;
#[cfg(compio_sim)]
use crate::time::start_date;
use crate::time::{Elapsed, Instant};

/// A core's clock, random numbers and tasks.
///
/// Cloning a runtime is cheap, and the clones share its random numbers, and the
/// record of its tasks' panics. A runtime stays on its core's thread: it is neither
/// `Send` nor `Sync`.
#[derive(Clone)]
pub struct Runtime {
    panics: Rc<Panics>,
    rng: Rc<RefCell<Rng>>,
}

impl Runtime {
    /// The runtime of a thread that compio runs.
    ///
    /// Sleeping and spawning panic on a thread that compio doesn't run. Only the
    /// handle of a task gets its panic: [`block_on_compio`](Self::block_on_compio)
    /// gives a runtime that ends on it too.
    #[must_use]
    pub fn compio() -> Self {
        Self::compio_with(Rc::default())
    }

    /// The runtime of a thread that compio runs, as [`compio`](Self::compio),
    /// which calls `report` with the message of the first of its tasks that
    /// panics.
    #[must_use]
    pub fn compio_reporting(report: impl FnOnce(String) + 'static) -> Self {
        Self::compio_with(Rc::new(Panics {
            report: Cell::new(Some(Box::new(report))),
            ..Panics::default()
        }))
    }

    fn compio_with(panics: Rc<Panics>) -> Self {
        Runtime {
            panics,
            rng: Rc::new(RefCell::new(Rng::from_os())),
        }
    }

    /// Runs `main`, with a runtime of compio's, on a runtime of compio's that it
    /// starts on this thread, until `main` finishes, and returns its output.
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
    pub fn block_on_compio<F: Future>(main: impl FnOnce(Runtime) -> F) -> io::Result<F::Output> {
        let compio = compio::runtime::Runtime::new()?;
        let panics = Rc::<Panics>::default();
        let runtime = Self::compio_with(Rc::clone(&panics));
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

    /// The current time.
    #[must_use]
    pub fn now(&self) -> Instant {
        #[cfg(compio_sim)]
        if let Some(now) = Instant::simulated_now() {
            return now;
        }
        Instant::from_std(std::time::Instant::now())
    }

    /// The wall-clock time, which may jump, unlike [`now`](Self::now): the system's in
    /// production, and in a simulation a fixed date plus the simulated time.
    #[must_use]
    pub fn system_time(&self) -> SystemTime {
        #[cfg(compio_sim)]
        if let Some(now) = Instant::simulated_now() {
            return start_date() + (now - Instant::default());
        }
        SystemTime::now()
    }

    /// Waits for `duration` from now.
    pub fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + use<> {
        self.sleep_until(self.now() + duration)
    }

    /// Waits until `deadline`. A deadline already past ends the wait at once.
    pub fn sleep_until(&self, deadline: Instant) -> impl Future<Output = ()> + use<> {
        async move {
            // compio-sim's clock moves only while every task waits, so the time
            // left, read when the wait starts, ends it on the deadline. compio-dst
            // runs no task outside a simulation
            #[cfg(compio_sim)]
            {
                let now = Instant::simulated_now().expect("compio-dst runs in a simulation");
                compio::time::sleep(deadline - now).await;
            }
            #[cfg(not(compio_sim))]
            compio::time::sleep_until(deadline.to_std()).await;
        }
    }

    /// Runs `future` for at most `duration` from now. If it hasn't finished by then,
    /// it is dropped, and the result is [`Elapsed`].
    pub fn timeout<F: Future>(
        &self,
        duration: Duration,
        future: F,
    ) -> impl Future<Output = Result<F::Output, Elapsed>> + use<F> {
        let sleep = self.sleep(duration);
        async move {
            let mut future = pin!(future);
            let mut sleep = pin!(sleep);
            poll_fn(|cx| match future.as_mut().poll(cx) {
                Poll::Ready(output) => Poll::Ready(Ok(output)),
                Poll::Pending => sleep.as_mut().poll(cx).map(|()| Err(Elapsed)),
            })
            .await
        }
    }

    /// Starts `future` as a task of this core.
    ///
    /// If the task panics, its handle resumes the panic, and the thread's run
    /// ends with it too: [`block_on_compio`](Self::block_on_compio)'s, or the
    /// seed of compio-sim's that runs it.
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

    /// Runs `f`, whose panic counts as that of a task of the runtime, and goes
    /// on.
    pub fn watch<T>(&self, f: impl FnOnce() -> T) -> T {
        self.panics.watch(f)
    }

    /// `future`, whose panic counts as that of a task of the runtime, and goes
    /// on: for the work that another's task runs.
    pub fn watched<F: Future>(&self, future: F) -> impl Future<Output = F::Output> + use<F> {
        recorded(Rc::clone(&self.panics), future)
    }

    /// A random number.
    #[must_use]
    pub fn random_u64(&self) -> u64 {
        self.rng.borrow_mut().next_u64()
    }

    /// A random number below `bound`, each as likely as the others.
    ///
    /// # Panics
    ///
    /// If `bound` is zero.
    #[must_use]
    pub fn random_below(&self, bound: u64) -> u64 {
        self.rng.borrow_mut().below(bound)
    }
}

impl fmt::Debug for Runtime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime")
            .field("panics", &self.panics)
            .finish_non_exhaustive()
    }
}

/// `future`, whose panic `panics` records before it goes on to compio's
/// executor, which keeps it for the task's handle.
async fn recorded<F: Future>(panics: Rc<Panics>, future: F) -> F::Output {
    let mut future = pin!(future);
    poll_fn(|cx| panics.watch(|| future.as_mut().poll(cx))).await
}

/// The first panic of the tasks of a runtime of compio's, which its executor
/// keeps from the thread, for [`Runtime::block_on_compio`] to end on.
/// What takes the message of a panic.
type Report = Box<dyn FnOnce(String)>;

#[derive(Default)]
struct Panics {
    /// The message of the first task that panicked.
    first: OnceCell<String>,
    /// The run of `block_on_compio`, to wake at the first panic.
    waiter: Cell<Option<Waker>>,
    /// What the first panic is told to, if anything.
    report: Cell<Option<Report>>,
}

impl Panics {
    /// Runs `f`, and records its panic, which goes on.
    fn watch<T>(&self, f: impl FnOnce() -> T) -> T {
        catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|panic| {
            self.record(&*panic);
            resume_unwind(panic)
        })
    }

    fn record(&self, panic: &(dyn Any + Send)) {
        if self.first.set(panic_message(panic)).is_err() {
            return;
        }
        if let Some(waiter) = self.waiter.take() {
            waiter.wake();
        }
        if let Some(report) = self.report.take() {
            report(panic_message(panic));
        }
    }

    /// Ready once a task has panicked.
    fn poll_first(&self, cx: &mut Context<'_>) -> Poll<()> {
        if self.first.get().is_some() {
            return Poll::Ready(());
        }
        self.waiter.set(Some(cx.waker().clone()));
        Poll::Pending
    }

    /// Panics with the message of the first task that panicked, if one has.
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
/// `panic!` gave, or `Box<dyn Any>` for another payload. A thread whose
/// [`Runtime::block_on_compio`] panicked returns such a payload to its join.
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

#[cfg(test)]
#[path = "test/runtime/mod.rs"]
mod tests;

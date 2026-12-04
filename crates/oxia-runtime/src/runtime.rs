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

use std::cell::RefCell;
use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use compio::runtime::ResumeUnwind;

use crate::rng::Rng;
use crate::sim;
use crate::time::{Elapsed, Instant};

/// A core's clock, random numbers and tasks.
///
/// Cloning a runtime is cheap, and the clones share its random numbers. A runtime
/// stays on its core's thread: it is neither `Send` nor `Sync`.
#[derive(Clone)]
pub struct Runtime {
    backend: Backend,
    rng: Rc<RefCell<Rng>>,
}

#[derive(Clone, Debug)]
enum Backend {
    Compio,
    Sim(sim::Handle),
}

impl Runtime {
    /// The runtime of a thread that compio runs.
    ///
    /// Sleeping and spawning panic on a thread that compio doesn't run.
    pub fn compio() -> Self {
        Self::new(Backend::Compio, Rng::from_os())
    }

    pub(crate) fn simulated(sim: sim::Handle, rng: Rng) -> Self {
        Self::new(Backend::Sim(sim), rng)
    }

    fn new(backend: Backend, rng: Rng) -> Self {
        Runtime {
            backend,
            rng: Rc::new(RefCell::new(rng)),
        }
    }

    /// The current time.
    pub fn now(&self) -> Instant {
        match &self.backend {
            Backend::Compio => Instant::from_std(std::time::Instant::now()),
            Backend::Sim(sim) => sim.now(),
        }
    }

    /// The wall-clock time, which may jump, unlike [`now`](Self::now): the system's in
    /// production, and in a simulation a fixed date plus the simulated time.
    pub fn system_time(&self) -> SystemTime {
        match &self.backend {
            Backend::Compio => SystemTime::now(),
            Backend::Sim(sim) => sim::start_date() + (sim.now() - Instant::default()),
        }
    }

    /// Waits for `duration` from now.
    pub fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + use<> {
        self.sleep_until(self.now() + duration)
    }

    /// Waits until `deadline`. A deadline already past ends the wait at once.
    pub fn sleep_until(&self, deadline: Instant) -> impl Future<Output = ()> + use<> {
        let backend = self.backend.clone();
        async move {
            match backend {
                Backend::Compio => compio::time::sleep_until(deadline.to_std()).await,
                Backend::Sim(sim) => sim.sleep_until(deadline).await,
            }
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
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        JoinHandle(match &self.backend {
            Backend::Compio => Join::Compio(compio::runtime::spawn(future)),
            Backend::Sim(sim) => Join::Sim(sim.spawn(future)),
        })
    }

    /// A random number.
    pub fn random_u64(&self) -> u64 {
        self.rng.borrow_mut().next_u64()
    }

    /// A random number below `bound`, each as likely as the others.
    ///
    /// # Panics
    ///
    /// If `bound` is zero.
    pub fn random_below(&self, bound: u64) -> u64 {
        self.rng.borrow_mut().below(bound)
    }
}

impl fmt::Debug for Runtime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime")
            .field("backend", &self.backend)
            .finish_non_exhaustive()
    }
}

/// A task that [`Runtime::spawn`] started. Awaiting it returns the task's output,
/// and resumes its panic if it panicked.
///
/// Dropping it cancels the task, as compio does. [`JoinHandle::detach`] lets the
/// task run on its own instead.
pub struct JoinHandle<T>(Join<T>);

enum Join<T> {
    Compio(compio::runtime::JoinHandle<T>),
    Sim(sim::JoinHandle<T>),
}

impl<T> JoinHandle<T> {
    /// Lets the task run to its end, with no one waiting for it.
    pub fn detach(self) {
        match self.0 {
            Join::Compio(handle) => handle.detach(),
            Join::Sim(handle) => handle.detach(),
        }
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        match &mut self.get_mut().0 {
            Join::Compio(handle) => Pin::new(handle).poll(cx).map(|result| {
                result
                    .resume_unwind()
                    .expect("only dropping its handle cancels a task")
            }),
            Join::Sim(handle) => Pin::new(handle).poll(cx),
        }
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;

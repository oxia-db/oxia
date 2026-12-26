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

//! The run of a test on compio, which ends on the panic of any of its tasks.

use std::any::Any;
use std::cell::RefCell;
use std::future::poll_fn;
use std::panic::resume_unwind;
use std::pin::pin;
use std::sync::Once;
use std::task::{Poll, Waker};
use std::{io, panic};

/// The run of a [`block_on_compio`] on this thread.
#[derive(Default)]
struct Run {
    /// Its `main` runs, whose panics are its own: it catches them, or ends.
    in_main: bool,
    expects_panics: bool,
    /// The message of the first task that panicked.
    first_panic: Option<String>,
    /// To wake the run at that panic.
    waker: Option<Waker>,
}

thread_local! {
    static RUN: RefCell<Option<Run>> = const { RefCell::new(None) };
}

/// Runs `main` on a runtime of compio's that it starts on this thread, until `main` finishes, and
/// returns its output: for the tests, which so end on the panic of any of their tasks, though
/// nobody awaits it. A binary has an async main.
///
/// # Errors
///
/// If compio can't start, such as when the process may open no more files.
///
/// # Panics
///
/// With the panic of `main`, or the message of the first of its tasks that panics, unless it
/// [expects](expect_panics) them. Only then do the tasks of `main` and `main` itself end, unfinished.
pub fn block_on_compio<F: Future>(main: F) -> io::Result<F::Output> {
    static HOOK: Once = Once::new();
    HOOK.call_once(note_panics);
    let compio = compio::runtime::Runtime::new()?;
    let running = Running(RUN.replace(Some(Run::default())));
    let output = compio.block_on(async {
        let mut main = pin!(main);
        poll_fn(|cx| {
            let has_panicked = with_run(|run| {
                run.waker = Some(cx.waker().clone());
                run.in_main = run.first_panic.is_none();
                !run.in_main
            });
            if has_panicked == Some(true) {
                return Poll::Ready(None);
            }
            let polled = main.as_mut().poll(cx).map(Some);
            with_run(|run| run.in_main = false);
            polled
        })
        .await
    });
    // It drops the tasks left, which it would leak if it were dropped while the panic unwinds. One
    // of them may have panicked in its last run, once `main` had finished
    drop(compio);
    let first_panic = with_run(|run| run.first_panic.take()).flatten();
    drop(running);
    if let Some(message) = first_panic {
        resume_unwind(Box::new(message));
    }
    Ok(output.expect("checked: only a panic ends it before main"))
}

/// Has the tasks of the [`block_on_compio`] of this thread panic without ending it: for a test of
/// what is left then.
pub fn expect_panics() {
    with_run(|run| run.expects_panics = true);
}

/// The run around the one of this thread, which comes back once it is dropped.
struct Running(Option<Run>);

impl Drop for Running {
    fn drop(&mut self) {
        RUN.set(self.0.take());
    }
}

fn with_run<T>(with: impl FnOnce(&mut Run) -> T) -> Option<T> {
    RUN.with_borrow_mut(|run| run.as_mut().map(with))
}

/// Has the hook of the panics, which runs on the thread that panics, tell the run of that thread.
fn note_panics() {
    let hook = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        let waker = with_run(|run| {
            if run.in_main || run.expects_panics || run.first_panic.is_some() {
                return None;
            }
            run.first_panic = Some(panic_message(info.payload()));
            run.waker.take()
        });
        if let Some(waker) = waker.flatten() {
            waker.wake();
        }
        hook(info);
    }));
}

/// The message of a panic's payload, as std's hook prints it: the text that
/// `panic!` gave, or `Box<dyn Any>` for another payload.
fn panic_message(panic: &(dyn Any + Send)) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "Box<dyn Any>".to_owned()
    }
}

#[cfg(test)]
#[path = "test/block_on_compio.rs"]
mod tests;

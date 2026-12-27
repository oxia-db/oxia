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

use std::time::Duration;

use oxia_rt::timeout;
use rustix::process::{Signal, getpid, kill_process};

use super::*;

/// Each signal comes before anyone waits for its context.
#[compio::test]
async fn test_notify_context_keeps_the_signals_caught_during_the_start() {
    for signal in [Signal::TERM, Signal::INT].repeat(50) {
        let tasks = Tasks::new(CancellationToken::new());
        let ctx = notify_context(&tasks).unwrap();
        kill_process(getpid(), signal).unwrap();
        ctx.cancelled().await;
        tasks.close().await;
    }
}

/// The signals that follow the first would end this process if they weren't caught: those that
/// come before the watch has ended, and those after, whose handlers write to a socket that nobody
/// has at the other end.
#[compio::test]
async fn test_notify_context_catches_the_signals_that_follow_the_first() {
    let tasks = Tasks::new(CancellationToken::new());
    let ctx = notify_context(&tasks).unwrap();
    for signal in [Signal::TERM, Signal::INT].repeat(50) {
        kill_process(getpid(), signal).unwrap();
        ctx.cancelled().await;
    }
    tasks.close().await;
    for signal in [Signal::TERM, Signal::INT].repeat(50) {
        kill_process(getpid(), signal).unwrap();
    }
}

/// The close of its tasks ends the watch, although no signal comes.
#[compio::test]
async fn test_notify_context_ends_with_its_tasks() {
    let tasks = Tasks::new(CancellationToken::new());
    let ctx = notify_context(&tasks).unwrap();
    let closed = timeout(Duration::from_secs(5), tasks.close()).await;
    closed.expect("the close doesn't wait for a signal");
    assert!(ctx.is_cancelled());
}

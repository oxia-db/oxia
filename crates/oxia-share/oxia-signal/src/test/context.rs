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

use oxia_rt::Runtime;
use rustix::process::{Signal, getpid, kill_process};

use super::*;

/// Each signal comes before anyone waits for its context.
#[test]
fn test_notify_context_keeps_the_signals_caught_during_the_start() {
    for signal in [Signal::TERM, Signal::INT].repeat(50) {
        let ctx = notify_context().unwrap();
        kill_process(getpid(), signal).unwrap();
        Runtime::block_on_compio(|_| async move { ctx.cancelled().await }).unwrap();
    }
}

/// The signals that follow the first would end this process if they weren't caught.
#[test]
fn test_notify_context_catches_the_signals_that_follow_the_first() {
    let ctx = notify_context().unwrap();
    for signal in [Signal::TERM, Signal::INT].repeat(50) {
        kill_process(getpid(), signal).unwrap();
        Runtime::block_on_compio(|_| ctx.cancelled()).unwrap();
    }
}

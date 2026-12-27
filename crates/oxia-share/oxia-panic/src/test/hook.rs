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

use std::process::{Command, Output};
use std::{env, thread};

use super::*;

/// A panic ends the process, whichever the thread, with the message of the hook that was set,
/// even one that would be caught.
#[test]
fn test_exit_on_panic_ends_the_process() {
    if is_child() {
        exit_on_panic();
        let _ = thread::spawn(|| panic!("a bug")).join();
        println!("it goes on");
        return;
    }
    let output = run_alone("test_exit_on_panic_ends_the_process");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("a bug"), "{stderr}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(!stdout.contains("it goes on"), "{stdout}");
}

/// Threads that panic together, and that hold what the process would drop as it exits, don't hold
/// it up.
#[test]
fn test_exit_on_panic_of_many_threads() {
    struct Stuck;
    impl Drop for Stuck {
        fn drop(&mut self) {
            loop {
                thread::park();
            }
        }
    }
    thread_local!(static STUCK: Stuck = const { Stuck });
    if is_child() {
        exit_on_panic();
        let threads = [(); 8].map(|()| {
            thread::spawn(|| {
                STUCK.with(|_| ());
                panic!("a bug")
            })
        });
        for thread in threads {
            let _ = thread.join();
        }
        return;
    }
    let output = run_alone("test_exit_on_panic_of_many_threads");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
}

const CHILD: &str = "OXIA_TEST_CHILD";

fn is_child() -> bool {
    env::var_os(CHILD).is_some()
}

/// Runs the test `test` alone, in a process of its own.
fn run_alone(test: &str) -> Output {
    Command::new(env::current_exe().unwrap())
        .args([&format!("hook::tests::{test}"), "--exact", "--nocapture"])
        .env(CHILD, "1")
        .output()
        .unwrap()
}

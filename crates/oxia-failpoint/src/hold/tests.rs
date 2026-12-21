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

use std::cell::Cell;
use std::future::{pending, ready};
use std::rc::Rc;

use oxia_rt::Runtime;

use super::*;

fn run(test: impl AsyncFnOnce(Runtime)) {
    Runtime::block_on_compio(async |runtime| test(runtime).await).unwrap();
}

#[test]
fn test_hold_wait_holds_until_released() {
    run(async |runtime| {
        let hold = Hold::default();
        let passed = Rc::new(Cell::new(false));
        let waiting = runtime.spawn({
            let hold = hold.clone();
            let passed = Rc::clone(&passed);
            async move {
                hold.wait().await;
                passed.set(true);
            }
        });
        hold.reached(1).await;
        assert!(!passed.get());
        hold.release();
        waiting.await;
        assert!(passed.get());
    });
}

#[test]
fn test_hold_wait_passes_once_released() {
    run(async |_| {
        let hold = Hold::new();
        hold.release();
        hold.wait().await;
        hold.wait().await;
        hold.reached(2).await;
    });
}

#[test]
fn test_hold_wait_unless_ends_with_the_future() {
    run(async |_| {
        let hold = Hold::new();
        assert_eq!(hold.wait_unless(ready(1)).await, Some(1));
        hold.reached(1).await;
    });
}

#[test]
fn test_hold_wait_unless_ends_with_the_release() {
    run(async |runtime| {
        let hold = Hold::new();
        let waiting = runtime.spawn({
            let hold = hold.clone();
            async move { hold.wait_unless(pending::<()>()).await }
        });
        hold.reached(1).await;
        hold.release();
        assert_eq!(waiting.await, None);
    });
}

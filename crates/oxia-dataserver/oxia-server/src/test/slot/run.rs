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
use std::rc::Rc;
use std::time::Duration;

use oxia_async::CancellationToken;

use super::*;

/// The tasks of a slot.
fn tasks() -> Tasks {
    Tasks::new(CancellationToken::new())
}

/// A change goes on once its caller is gone.
#[compio::test]
async fn test_run_to_end_outlives_its_caller() {
    let tasks = tasks();
    let done = Rc::new(Cell::new(false));
    let change = run_to_end(&tasks, {
        let done = Rc::clone(&done);
        async move {
            oxia_rt::sleep(Duration::from_millis(20)).await;
            done.set(true);
            Ok(())
        }
    });
    let ended = oxia_rt::timeout(Duration::from_millis(1), change).await;
    assert!(ended.is_err() && !done.get());
    // The slot that stops waits for it, and doesn't cut it
    tasks.close().await;
    assert!(done.get());

    let answer = run_to_end(&tasks, async { Ok(5) }).await;
    assert_eq!(answer.unwrap(), 5);
    let refused = run_to_end(&tasks, async { Err::<(), _>(Status::aborted("x")) });
    assert_eq!(refused.await.unwrap_err().code(), Code::Aborted);
}

/// A change that panics answers its call.
#[compio::test]
async fn test_run_to_end_of_a_change_that_panics() {
    let change = async { panic!("the change panics") };
    let answer = run_to_end::<()>(&tasks(), change).await;
    assert_eq!(answer.unwrap_err().code(), Code::Internal);
}

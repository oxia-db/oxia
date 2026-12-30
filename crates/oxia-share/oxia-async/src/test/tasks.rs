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

use super::*;

#[compio::test]
async fn a_close_cancels_the_tasks_and_waits_for_them() {
    let tasks = Tasks::new(CancellationToken::new());
    let ended = Rc::new(Cell::new(0));
    for _ in 0..3 {
        let (ctx, ended) = (tasks.ctx().clone(), Rc::clone(&ended));
        tasks.spawn(async move {
            ctx.cancelled().await;
            // What a task does before it ends, the close waits for
            oxia_rt::sleep(Duration::from_millis(5)).await;
            ended.set(ended.get() + 1);
        });
    }
    oxia_rt::sleep(Duration::from_millis(1)).await;
    assert_eq!(ended.get(), 0);
    tasks.close().await;
    assert_eq!(ended.get(), 3);
    // Closed again, it has nothing to wait for
    tasks.close().await;
}

#[compio::test]
async fn a_context_cancels_the_tasks_below_it_and_not_those_beside_it() {
    let shard = CancellationToken::new();
    let role = Tasks::new(shard.child_token());
    let other = Tasks::new(shard.child_token());
    let below = Tasks::new(role.ctx().child_token());
    role.close().await;
    assert!(below.ctx().is_cancelled());
    assert!(!other.ctx().is_cancelled());
    assert!(!shard.is_cancelled());
    shard.cancel();
    assert!(other.ctx().is_cancelled());
}

#[compio::test]
async fn dropped_tasks_are_cancelled() {
    let tasks = Tasks::new(CancellationToken::new());
    let ctx = tasks.ctx().clone();
    drop(tasks);
    assert!(ctx.is_cancelled());
}

/// The task goes on once its caller is gone, and the close waits for it, and doesn't cut it.
#[compio::test]
async fn a_task_that_runs_outlives_its_caller() {
    let tasks = Tasks::new(CancellationToken::new());
    let done = Rc::new(Cell::new(false));
    let running = tasks.run({
        let done = Rc::clone(&done);
        async move {
            oxia_rt::sleep(Duration::from_millis(20)).await;
            done.set(true);
        }
    });
    let ended = oxia_rt::timeout(Duration::from_millis(1), running).await;
    assert!(ended.is_err() && !done.get());
    tasks.close().await;
    assert!(done.get());
}

/// It starts without a poll of what gives its output, which comes whenever it is waited for.
#[compio::test]
async fn a_task_that_runs_starts_at_once() {
    let tasks = Tasks::new(CancellationToken::new());
    let started = Rc::new(Cell::new(false));
    let running = tasks.run({
        let started = Rc::clone(&started);
        async move {
            started.set(true);
            5
        }
    });
    oxia_rt::sleep(Duration::from_millis(1)).await;
    assert!(started.get());
    assert_eq!(running.await, Some(5));
}

#[compio::test]
async fn a_task_that_panics_as_it_runs_gives_nothing() {
    let tasks = Tasks::new(CancellationToken::new());
    let running = tasks.run(async { panic!("the task panics") });
    assert_eq!(running.await, None::<()>);
    tasks.close().await;
}

/// The close waits for work that runs on the task of its caller, and doesn't cut it. It waits no more
/// for work that is dropped.
#[compio::test]
async fn a_close_waits_for_the_work_that_is_tracked() {
    let tasks = Rc::new(Tasks::new(CancellationToken::new()));
    let (work, dropped) = (tasks.track(async { 5 }), tasks.track(async {}));
    let closing = oxia_rt::spawn({
        let tasks = Rc::clone(&tasks);
        async move { tasks.close().await }
    });
    drop(dropped);
    oxia_rt::sleep(Duration::from_millis(1)).await;
    assert!(tasks.is_closing() && !closing.is_finished());
    assert_eq!(work.await, 5);
    closing.await.unwrap();
}

#[compio::test]
async fn tasks_are_closing_once_their_context_ends() {
    let closed = Tasks::new(CancellationToken::new());
    assert!(!closed.is_closing());
    closed.close().await;
    assert!(closed.is_closing());

    let component = CancellationToken::new();
    let below = Tasks::new(component.child_token());
    assert!(!below.is_closing());
    component.cancel();
    assert!(below.is_closing());
}

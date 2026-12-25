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

#[test]
fn a_close_cancels_the_tasks_and_waits_for_them() {
    Runtime::block_on_compio(|runtime| async move {
        let tasks = Tasks::new(runtime.clone(), CancellationToken::new());
        let ended = Rc::new(Cell::new(0));
        for _ in 0..3 {
            let (ctx, ended, runtime) = (tasks.ctx().clone(), Rc::clone(&ended), runtime.clone());
            tasks.spawn(async move {
                ctx.cancelled().await;
                // What a task does before it ends, the close waits for
                runtime.sleep(Duration::from_millis(5)).await;
                ended.set(ended.get() + 1);
            });
        }
        runtime.sleep(Duration::from_millis(1)).await;
        assert_eq!(ended.get(), 0);
        tasks.close().await;
        assert_eq!(ended.get(), 3);
        // Closed again, it has nothing to wait for
        tasks.close().await;
    })
    .expect("compio starts");
}

#[test]
fn a_context_cancels_the_tasks_below_it_and_not_those_beside_it() {
    Runtime::block_on_compio(|runtime| async move {
        let shard = CancellationToken::new();
        let role = Tasks::new(runtime.clone(), shard.child_token());
        let other = Tasks::new(runtime.clone(), shard.child_token());
        let below = Tasks::new(runtime.clone(), role.ctx().child_token());
        role.close().await;
        assert!(below.ctx().is_cancelled());
        assert!(!other.ctx().is_cancelled());
        assert!(!shard.is_cancelled());
        shard.cancel();
        assert!(other.ctx().is_cancelled());
    })
    .expect("compio starts");
}

#[test]
fn dropped_tasks_are_cancelled() {
    Runtime::block_on_compio(|runtime| async move {
        let tasks = Tasks::new(runtime, CancellationToken::new());
        let ctx = tasks.ctx().clone();
        drop(tasks);
        assert!(ctx.is_cancelled());
    })
    .expect("compio starts");
}

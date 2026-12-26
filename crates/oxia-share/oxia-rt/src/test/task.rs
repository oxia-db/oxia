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

use super::*;
use crate::{block_on_compio, spawn};

/// The other tasks run once each before one that yields goes on.
#[test]
fn test_yield_now_gives_way_to_the_other_tasks() {
    block_on_compio(async move {
        let ran = Rc::new(Cell::new(0));
        let counts = |ran: &Rc<Cell<i32>>| {
            let ran = Rc::clone(ran);
            async move { ran.set(ran.get() + 1) }
        };
        for _ in 0..3 {
            spawn(counts(&ran)).detach();
        }
        assert_eq!(ran.get(), 0);
        yield_now().await;
        assert_eq!(ran.get(), 3);
    })
    .expect("compio starts");
}

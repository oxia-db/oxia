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

//! The shards that a core runs, as Go's shards director keeps its leader and
//! follower controllers ([routing](../../../../../docs/rust/3-routing.md)
//! §6): by their id, each opened by the first call that opens it.
//!
//! Not ported yet: a shard that leaves the table, when it is deleted or fails
//! to open, which comes with the controllers; the close of the table, which
//! refuses the calls with `ErrResourceUnavailable` from then on, with the
//! shutdown of the server; and the table of the cores that run the shards,
//! with the cores.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::rc::Rc;

use super::stream::ShardEnd;

#[cfg(test)]
mod tests;

/// A shard, as the router sees it: what serves the calls to it.
pub trait Shard: 'static {
    /// Takes `stream`, a call to the shard: the shard reads its frames, and
    /// answers it, from then on.
    fn open(self: Rc<Self>, stream: ShardEnd);
}

/// The shards that a core runs.
///
/// The core owns it. The routers of its two ports ask it for the shard of a
/// call, and only its own methods add one. The tasks of the core run one at a
/// time, and none holds a borrow of it across a wait.
pub struct Shards<S> {
    running: RefCell<HashMap<i64, Rc<S>>>,
    /// Makes the shard that a call opens.
    new_shard: Box<dyn Fn(i64) -> S>,
}

impl<S> Shards<S> {
    /// A table with no shards: `new_shard` makes the one that a call opens,
    /// which opens its log and its database itself, as the call asks.
    pub fn new(new_shard: impl Fn(i64) -> S + 'static) -> Self {
        Shards {
            running: RefCell::default(),
            new_shard: Box::new(new_shard),
        }
    }

    /// The shard `shard`, if the core runs it.
    pub fn get(&self, shard: i64) -> Option<Rc<S>> {
        self.running.borrow().get(&shard).cloned()
    }

    /// The shard `shard`, which is opened if the core doesn't run it: at
    /// once, so that the calls that race for a new shard get the same one.
    pub fn get_or_open(&self, shard: i64) -> Rc<S> {
        let mut running = self.running.borrow_mut();
        let opened = running
            .entry(shard)
            .or_insert_with(|| Rc::new((self.new_shard)(shard)));
        Rc::clone(opened)
    }
}

impl<S> fmt::Debug for Shards<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut running: Vec<_> = self.running.borrow().keys().copied().collect();
        running.sort_unstable();
        f.debug_struct("Shards")
            .field("running", &running)
            .finish_non_exhaustive()
    }
}

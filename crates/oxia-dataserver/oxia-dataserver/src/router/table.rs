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

//! The table of the shards of a server, which says which core runs each one
//! ([routing](../../../../../../docs/rust/3-routing.md) §6).
//!
//! The control thread owns it, and places each shard on a core when a call
//! first opens it. Each core keeps a copy
//! ([`Shards`](super::shards::Shards)), which the control thread keeps up to
//! date, and asks the control thread where the copy doesn't help.
//!
//! The changes and the answers come to a core through its one inbox, in the
//! order that they were sent ([`inbox`](super::inbox)). So an answer needs no
//! more than to come: the copy has by then every change that the table had
//! when the control thread took the question. And as a shard leaves the table
//! before its core sends a call for it back, the question that follows never
//! finds the shard where it was.
//!
//! The shutdown of the server closes the table: it places no more shards,
//! and closes the copy of each core, whose inbox then has every shard that
//! the table placed on the core, and none of the answers that follow.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::iter;

use tokio::sync::oneshot;

use super::inbox::{Sender, ToCore};
use super::stream::CoreId;

#[cfg(test)]
#[path = "../test/router/table.rs"]
mod tests;

/// What a core sends to the control thread.
#[derive(Debug)]
pub enum ToControl {
    /// A call on `core` asks where `shard` runs.
    Find {
        /// The core that asks.
        core: CoreId,
        /// The shard of the call.
        shard: i64,
        /// Whether the call opens the shard, if no core runs it.
        open: bool,
        /// What the call waits for, which comes back to its core in the
        /// [`Answer`](Update::Answer).
        answer: oneshot::Sender<()>,
    },
    /// `shard` has left the core that ran it.
    Left {
        /// The shard.
        shard: i64,
    },
    /// The server shuts down, as Go's director closes: the table places no
    /// more shards, and closes the copy of each core
    /// ([`Update::Close`]).
    Close {
        /// What each core answers once it has closed its copy: one for each
        /// core, in their order.
        closed: Vec<oneshot::Sender<()>>,
    },
}

/// What the control thread tells a core of the table.
#[derive(Debug)]
pub enum Update {
    /// `core` runs `shard` from now on.
    Added {
        /// The shard.
        shard: i64,
        /// Its core.
        core: CoreId,
    },
    /// No core runs `shard` any more.
    Removed {
        /// The shard.
        shard: i64,
    },
    /// The answer to a question of the core's, for the call that waits for
    /// it: the updates before it have told the core what it asked. It goes
    /// through the inbox rather than straight to the call, whose task no
    /// other thread then wakes.
    Answer(oneshot::Sender<()>),
    /// The table has closed: the core's copy refuses every call from now on,
    /// which the core answers with the sender. It comes before the answers to
    /// the questions that the table takes after its close, and after every
    /// shard that the table placed on the core.
    Close(oneshot::Sender<()>),
}

/// The table of the shards. The control thread owns it, and the cores reach
/// it only through the letters that its inbox hands to [`take`](Self::take).
#[derive(Debug)]
pub struct RouteTable {
    /// The core of each shard that runs.
    cores: HashMap<i64, CoreId>,
    /// How many shards each core runs.
    loads: Vec<usize>,
    inboxes: Vec<Sender<ToCore>>,
    /// Whether the server shuts down: the table places no more shards.
    closed: bool,
}

impl RouteTable {
    /// A table with no shards, with the senders to the `inboxes` of all the
    /// cores, in order.
    #[must_use]
    pub fn new(inboxes: Vec<Sender<ToCore>>) -> Self {
        RouteTable {
            cores: HashMap::new(),
            loads: vec![0; inboxes.len()],
            inboxes,
            closed: false,
        }
    }

    /// Takes a letter of a core, or of the server's shutdown.
    pub fn take(&mut self, letter: ToControl) {
        match letter {
            ToControl::Find {
                core,
                shard,
                open,
                answer,
            } => {
                if open && !self.closed {
                    self.open(shard);
                }
                self.tell(core, Update::Answer(answer));
            }
            ToControl::Left { shard } => self.remove(shard),
            ToControl::Close { closed } => {
                self.closed = true;
                let cores = (0..self.inboxes.len()).map(CoreId);
                for (core, closed) in iter::zip(cores, closed) {
                    self.tell(core, Update::Close(closed));
                }
            }
        }
    }

    /// Places `shard` on the core that runs the fewest shards, the first one
    /// of them, unless a core runs it.
    pub fn open(&mut self, shard: i64) {
        let Entry::Vacant(place) = self.cores.entry(shard) else {
            return;
        };
        let loads = self.loads.iter_mut().enumerate();
        let (core, load) = loads
            .min_by_key(|(_, load)| **load)
            .expect("a server has a core");
        *load += 1;
        let core = CoreId(core);
        place.insert(core);
        // Its core first: it has the shard before another can send it a call
        self.tell(core, Update::Added { shard, core });
        self.tell_others(core, || Update::Added { shard, core });
    }

    /// Removes `shard`, which has left its core.
    fn remove(&mut self, shard: i64) {
        let core = self.cores.remove(&shard);
        let core = core.expect("a shard leaves the table once");
        self.loads[core.0] -= 1;
        self.tell_others(core, || Update::Removed { shard });
    }

    fn tell(&self, core: CoreId, update: Update) {
        self.inboxes[core.0].send(ToCore::Shards(update));
    }

    /// Tells every core but `core`.
    fn tell_others(&self, core: CoreId, update: impl Fn() -> Update) {
        let cores = (0..self.inboxes.len()).map(CoreId);
        cores
            .filter(|&other| other != core)
            .for_each(|other| self.tell(other, update()));
    }
}

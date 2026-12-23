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
//! The calls that a data server serves on the slot of their shard
use std::cell::{Cell, OnceCell, RefCell};
use std::collections::BTreeMap;
use std::fmt;
use std::pin::Pin;
use std::rc::{Rc, Weak};

use grpc_compio::server::MailboxRef;
use oxia_dsdp::controller::shard_director::TableEntry;
use oxia_stream::stream::ShardEnd;

use super::messages::ToCp;

#[cfg(test)]
#[path = "../test/slots/shards.rs"]
mod tests;

/// A shard, as its slot sees it: what serves the calls to it.
///
/// Its slot makes it once the control slot has assigned it there, for a call
/// that opens it. That call may never come to open it, if its client went
/// away: a shard that no call has opened yet answers the others as the slot
/// does for a shard that it doesn't have.
pub trait Shard: 'static {
    /// Takes `stream`, a call to the shard: the shard reads its frames, and
    /// answers it, from then on.
    fn open(self: Rc<Self>, stream: ShardEnd);

    /// Closes the shard, as the server shuts down, as Go's director closes its
    /// controllers: it ends the calls that it has, whose ports wait for them
    /// to end, and closes its log and its database. It gets no call after.
    fn close(self: Rc<Self>) -> impl Future<Output = ()>;
}

/// The shards that a data slot runs, by their id.
///
/// The slot owns it. Its tasks run one at a time, and none holds a borrow of
/// it across a wait.
pub struct Shards<S> {
    running: RefCell<BTreeMap<i64, Rc<S>>>,
    /// How many shards the slot has deleted: an answer of the control slot
    /// that says that a shard is here is old if one was deleted since the
    /// question.
    deleted: Cell<u64>,
    /// Whether the server closes: the slot makes no more shards.
    closed: Cell<bool>,
    /// Makes a shard that the control slot assigned to the slot.
    new_shard: Box<dyn Fn(i64, Entry<S>) -> S>,
    /// The mailbox of the control slot, once the slot has started.
    control: Rc<OnceCell<MailboxRef<ToCp>>>,
}

impl<S> Shards<S> {
    /// The shards of a slot that runs none yet. `new_shard` makes each one,
    /// with the entry that it leaves by: a shard opens its log and its
    /// database itself, as its calls ask.
    pub(crate) fn new(
        control: Rc<OnceCell<MailboxRef<ToCp>>>,
        new_shard: Box<dyn Fn(i64, Entry<S>) -> S>,
    ) -> Rc<Self> {
        Rc::new(Shards {
            running: RefCell::default(),
            deleted: Cell::new(0),
            closed: Cell::new(false),
            new_shard,
            control,
        })
    }

    /// The shard `shard`, if the slot runs it.
    pub(crate) fn get(&self, shard: i64) -> Option<Rc<S>> {
        self.running.borrow().get(&shard).cloned()
    }

    /// How many shards the slot has deleted.
    pub(crate) fn deleted(&self) -> u64 {
        self.deleted.get()
    }

    /// The shard `shard`, which the control slot assigned to the slot: made
    /// now, if the slot doesn't run it. None once the server closes.
    pub(crate) fn get_or_create(self: &Rc<Self>, shard: i64) -> Option<Rc<S>> {
        if self.closed.get() {
            return None;
        }
        if let Some(running) = self.get(shard) {
            return Some(running);
        }
        let entry = Entry {
            shards: Rc::downgrade(self),
            shard,
        };
        let made = Rc::new((self.new_shard)(shard, entry));
        self.running.borrow_mut().insert(shard, Rc::clone(&made));
        Some(made)
    }
}

impl<S: Shard> Shards<S> {
    /// Closes the shards of the slot, one at a time, in the order of their
    /// ids, as Go's director closes its controllers. The slot makes none
    /// after.
    pub(crate) async fn close(&self) {
        self.closed.set(true);
        for shard in self.running.take().into_values() {
            shard.close().await;
        }
    }
}

impl<S> fmt::Debug for Shards<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let running: Vec<_> = self.running.borrow().keys().copied().collect();
        f.debug_struct("Shards")
            .field("running", &running)
            .finish_non_exhaustive()
    }
}

/// The entry of a shard in the shards of its slot, which the shard gets when
/// it is made, to leave by.
#[derive(Debug)]
pub struct Entry<S> {
    shards: Weak<Shards<S>>,
    shard: i64,
}

impl<S> Entry<S> {
    /// Takes the shard, whose files are deleted, off its slot, once the
    /// control slot has heard of it: a call that opens the shard again may go
    /// to another slot. Until then, the calls for it still find it here, and
    /// it refuses them.
    ///
    /// The other way round, a call in between would ask the control slot,
    /// hear that the shard is here, and make it again, while the control slot
    /// then gives it to another slot too.
    pub(crate) async fn leave(self) {
        // None once the slot has stopped, with all its shards
        let Some(shards) = self.shards.upgrade() else {
            return;
        };
        if let Some(control) = shards.control.get() {
            // Fails only once the control slot has stopped, and so the server
            let _ = control.mail(ToCp::Left { shard: self.shard }).await;
        }
        shards.running.borrow_mut().remove(&self.shard);
        shards.deleted.set(shards.deleted.get() + 1);
    }
}

impl<S: 'static> TableEntry for Entry<S> {
    fn leave(self: Box<Self>) -> Pin<Box<dyn Future<Output = ()>>> {
        Box::pin(Entry::leave(*self))
    }
}

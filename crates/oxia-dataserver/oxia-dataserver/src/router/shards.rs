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

//! The shards of a server, as one of its cores knows them
//! ([routing](../../../../../../docs/rust/3-routing.md) §6): those that it runs,
//! by their id, as Go's shards director keeps its leader and follower
//! controllers, and the core that runs each of the others.
//!
//! It is the core's copy of the table of the control thread
//! ([`table`](super::table)), and can be behind it. That never shows: a core
//! that no longer runs the shard of a call sends the call back, and the
//! router then asks the control thread, as it does for a shard that the copy
//! doesn't have.
//!
//! The shutdown of the server closes the table, which closes each copy
//! ([`Update::Close`]): from then on, a call for any shard is refused with
//! `ErrResourceUnavailable`, as Go's director refuses it once closed. Then
//! each core closes the shards that it runs
//! ([`close_running`](Shards::close_running)).
//!
//! Not ported yet: what has a shard leave ([`Entry::leave`]), its deletion or
//! a failure to open, what the calls that still wait for it get, and the
//! counts of the leaders and of the followers (`oxia_server_leaders_count`
//! and `oxia_server_followers_count`), which come with the controllers.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt;
use std::rc::{Rc, Weak};

use oxia_error::ProtocolError;
use tokio::sync::oneshot;

use super::inbox::Sender;
use super::stream::{CoreId, ShardEnd};
use super::table::{ToControl, Update};

#[cfg(test)]
#[path = "../test/router/shards.rs"]
mod tests;

/// A shard, as the router sees it: what serves the calls to it.
///
/// Its core makes it as soon as the control thread places it there, for a
/// call that opens it. Other calls may come before that one, and that one may
/// never come, if its client went away. So a shard that no call has opened
/// yet answers the others as the router does for a shard that no core runs.
pub trait Shard: 'static {
    /// Takes `stream`, a call to the shard: the shard reads its frames, and
    /// answers it, from then on.
    fn open(self: Rc<Self>, stream: ShardEnd);

    /// Closes the shard, as the server shuts down, as Go's director closes its
    /// controllers: it ends the calls that it has, whose ports wait for them
    /// to end, and closes its log and its database. It gets no call after.
    fn close(self: Rc<Self>) -> impl Future<Output = ()>;
}

/// Where a shard runs.
#[derive(Debug)]
pub enum Place<S> {
    /// On this core.
    Here(Rc<S>),
    /// On another core, unless it has left it since.
    There(CoreId),
}

impl<S> Clone for Place<S> {
    fn clone(&self) -> Self {
        match self {
            Place::Here(shard) => Place::Here(Rc::clone(shard)),
            Place::There(core) => Place::There(*core),
        }
    }
}

/// The shards of the server, as a core knows them.
///
/// The core owns it. Only the [`Update`]s of the control thread change it,
/// and the shards of the core that leave it. The tasks of the core run one at
/// a time, and none holds a borrow of it across a wait.
pub struct Shards<S> {
    core: CoreId,
    places: RefCell<HashMap<i64, Place<S>>>,
    /// Whether the table has closed: the copy refuses every call.
    closed: Cell<bool>,
    /// Makes a shard that the control thread places on the core.
    new_shard: Box<dyn Fn(i64, Entry<S>) -> S>,
    control: Sender<ToControl>,
}

impl<S> Shards<S> {
    /// The shards as `core` knows them in a server that runs none yet, with
    /// the sender to the inbox of its `control` thread. `new_shard` makes the
    /// ones that the core runs, each with the entry that it leaves by: a
    /// shard opens its log and its database itself, as its calls ask.
    pub fn new(
        core: CoreId,
        control: Sender<ToControl>,
        new_shard: impl Fn(i64, Entry<S>) -> S + 'static,
    ) -> Rc<Self> {
        Rc::new(Shards {
            core,
            places: RefCell::default(),
            closed: Cell::new(false),
            new_shard: Box::new(new_shard),
            control,
        })
    }

    /// Where `shard` runs, as far as the core knows. It is right about the
    /// shards of this core. Another core may no longer run the shard, and a
    /// shard that has no place may have one since: [`ask`](Self::ask) says.
    /// None once the table has closed.
    pub fn get(&self, shard: i64) -> Option<Place<S>> {
        if self.closed.get() {
            return None;
        }
        self.places.borrow().get(&shard).cloned()
    }

    /// The shard `shard`, if this core runs it.
    pub fn running(&self, shard: i64) -> Option<Rc<S>> {
        match self.get(shard)? {
            Place::Here(shard) => Some(shard),
            Place::There(_) => None,
        }
    }

    /// Asks the control thread where `shard` runs: on no core, or, if the
    /// call is to `open` it, on the one that the control thread then picks,
    /// the same for all the calls that race to open it.
    ///
    /// Each call asks for itself: the answer to an earlier question could be
    /// older than the call. Once the table has closed, or without a control
    /// thread, which stops with the server, the answer is
    /// `ErrResourceUnavailable`.
    pub async fn ask(&self, shard: i64, open: bool) -> Result<Option<Place<S>>, ProtocolError> {
        loop {
            let (answer, answered) = oneshot::channel();
            self.control.send(ToControl::Find {
                core: self.core,
                shard,
                open,
                answer,
            });
            let answered = answered.await;
            answered.map_err(|_| ProtocolError::ResourceUnavailable)?;
            // The table closes the copy before it answers the questions
            // that it takes after its close
            if self.closed.get() {
                return Err(ProtocolError::ResourceUnavailable);
            }
            let place = self.get(shard);
            // Opened, the shard may have left again before this task ran
            if place.is_some() || !open {
                return Ok(place);
            }
        }
    }

    /// Takes what the control thread tells the core.
    pub fn take(self: &Rc<Self>, update: Update) {
        match update {
            Update::Added { shard, core } => {
                let place = if core == self.core {
                    let shards = Rc::downgrade(self);
                    Place::Here(Rc::new((self.new_shard)(shard, Entry { shards, shard })))
                } else {
                    Place::There(core)
                };
                self.places.borrow_mut().insert(shard, place);
            }
            Update::Removed { shard } => {
                self.places.borrow_mut().remove(&shard);
            }
            Update::Answer(answer) => {
                // The call may have ended, and no longer wait
                let _ = answer.send(());
            }
            Update::Close(closed) => {
                self.closed.set(true);
                // Fails if the control thread has stopped
                let _ = closed.send(());
            }
        }
    }
}

impl<S: Shard> Shards<S> {
    /// Closes the shards that the core runs, one at a time, in the order of
    /// their ids, as Go's director closes its controllers, once the table has
    /// closed the copy: the core runs none after.
    pub async fn close_running(&self) {
        let places = self.places.take();
        let mut running: Vec<_> = places
            .into_iter()
            .filter_map(|(id, place)| match place {
                Place::Here(shard) => Some((id, shard)),
                Place::There(_) => None,
            })
            .collect();
        running.sort_unstable_by_key(|(id, _)| *id);
        for (_, shard) in running {
            shard.close().await;
        }
    }
}

impl<S> fmt::Debug for Shards<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let places = self.places.borrow();
        let running = places
            .iter()
            .filter(|(_, place)| matches!(place, Place::Here(_)));
        let mut running: Vec<_> = running.map(|(shard, _)| *shard).collect();
        running.sort_unstable();
        f.debug_struct("Shards")
            .field("running", &running)
            .finish_non_exhaustive()
    }
}

/// The entry of a shard in the table, which the shard gets when it is made,
/// to leave by.
#[derive(Debug)]
pub struct Entry<S> {
    shards: Weak<Shards<S>>,
    shard: i64,
}

impl<S> Entry<S> {
    /// Takes the shard off the table. The router then finds no shard for the
    /// calls to it, and one that opens it opens a new one, maybe on another
    /// core.
    ///
    /// So the shard must have closed its log and its database before, and
    /// ends the call that had it leave only after. The calls that it has got
    /// are still its own to answer. It leaves once.
    pub fn leave(&self) {
        // None once the core has stopped, with all its shards
        if let Some(shards) = self.shards.upgrade() {
            shards.places.borrow_mut().remove(&self.shard);
            shards.control.send(ToControl::Left { shard: self.shard });
        }
    }
}

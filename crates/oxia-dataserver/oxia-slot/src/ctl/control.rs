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

//! The ctl of a server, and what it answers.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use grpc_compio::routing::SlotId;
use oxia_async::Publisher;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use roble::Fs;

use super::manifest::{Binding, Manifest};
use super::route_table::RouteTable;
use crate::assignments::{Assignments, Logged, SlotAssignments};
use crate::error::SlotError;

#[cfg(test)]
#[path = "../test/ctl/control.rs"]
mod tests;

/// Where a shard is, and the instance that the server is bound to, which the
/// data slot that asks keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    /// On `slot`.
    Slot {
        /// The slot of the shard.
        slot: SlotId,
        /// None in a standalone server.
        instance_id: Option<String>,
    },
    /// On no slot.
    None {
        /// None in a standalone server.
        instance_id: Option<String>,
    },
    /// Unknown: no handshake has bound the server yet.
    NotInitialized,
}

/// What changes a whole data server: the instance that it is bound to, the assignments, and the
/// data slot of each shard.
///
/// Its owner makes one change at a time: two coordinators may call at once, as one takes over
/// from the other.
pub(crate) trait ServerCtl {
    /// Binds the server to the instance `instance_id`, for good: once this returns, the
    /// `MANIFEST` has it.
    ///
    /// # Errors
    ///
    /// The server stays as it was:
    /// - [`SlotError::ServerClosing`]: it closes.
    /// - [`SlotError::InstanceIdEmpty`]: the id is empty.
    /// - [`SlotError::InstanceIdMismatch`]: it is bound to another instance.
    /// - [`SlotError::ManifestWriteFailed`]: the `MANIFEST` can't be written.
    ///
    /// # Panics
    ///
    /// On a standalone server, which no coordinator calls.
    #[allow(
        async_fn_in_trait,
        reason = "the ctl runs on the thread of its slot: its futures are not sent"
    )]
    async fn bind(&self, instance_id: &str) -> Result<Binding, SlotError>;

    /// Gives the data slots, which watch them, a new version of the `assignments`, with what the
    /// calls look up in it.
    ///
    /// # Errors
    ///
    /// [`SlotError::ServerClosing`]: the server closes, and the data slots keep the version before.
    fn assign(&self, assignments: ShardAssignments) -> Result<(), SlotError>;

    /// Where `shard` is.
    fn find_shard(&self, shard: i64) -> Found;

    /// Where `shard` is, for a call that opens it: a shard that no data slot has is assigned the
    /// one with the least load, of its shards and of those that lead, and stays there until it is
    /// [removed](Self::remove_shard).
    ///
    /// Only a call of the server's own instance assigns a slot, which `instance_id` names, or
    /// None on a standalone server, and only until the server closes. For another, this is
    /// [`find_shard`](Self::find_shard).
    fn find_or_assign_shard(&self, shard: i64, instance_id: Option<&str>) -> Found;

    /// Forgets the data slot of `shard`, which was deleted there.
    fn remove_shard(&self, shard: i64);

    /// Changes nothing from now on: the server closes.
    fn close(&self);
}

/// The [`ServerCtl`] of a server.
pub(super) struct Ctl<F: Fs> {
    /// Whether the server closes: nothing changes any more.
    closing: Cell<bool>,
    routes: RefCell<RouteTable>,
    /// How many shards of a data slot lead.
    leaders: Box<dyn Fn(SlotId) -> usize>,
    /// The instance that the server is bound to. None in a standalone server.
    manifest: Option<Manifest<F>>,
    /// Gives the data slots the latest assignments, which they watch.
    assignments: Publisher<Arc<Assignments>>,
    /// The latest of them, which the health of the server is told from.
    latest: Rc<SlotAssignments>,
}

impl<F: Fs> Ctl<F> {
    /// The ctl of a server of `data_slots`, with its `manifest`, if
    /// it isn't standalone, which gives them the `assignments`. The instance that the
    /// `MANIFEST` has counts as the handshake: a server that starts again serves at once.
    ///
    /// `leaders` says how many shards of a data slot lead, which the ctl doesn't know: it asks as it
    /// assigns a slot.
    pub(super) fn new(
        data_slots: usize,
        leaders: impl Fn(SlotId) -> usize + 'static,
        manifest: Option<Manifest<F>>,
        assignments: Publisher<Arc<Assignments>>,
    ) -> Self {
        Ctl {
            closing: Cell::new(false),
            routes: RefCell::new(RouteTable::new(data_slots)),
            leaders: Box::new(leaders),
            manifest,
            assignments,
            latest: Rc::default(),
        }
    }

    /// The instance that the server is bound to, if it is.
    pub(super) fn instance_id(&self) -> Option<&str> {
        self.manifest.as_ref().and_then(Manifest::instance_id)
    }

    /// The latest assignments, before any data slot has them. They close with the ctl, or before, by
    /// whoever runs it.
    pub(super) fn assignments(&self) -> &Rc<SlotAssignments> {
        &self.latest
    }

    fn check_open(&self) -> Result<(), SlotError> {
        if self.closing.get() {
            return Err(SlotError::ServerClosing);
        }
        Ok(())
    }

    /// Where the shard is that `look_up` finds in the table, for the instance that the server is
    /// bound to: nowhere yet, and nothing looks, until a handshake binds it.
    fn found(
        &self,
        look_up: impl FnOnce(&mut RouteTable, Option<&str>) -> Option<SlotId>,
    ) -> Found {
        let bound = self.instance_id();
        if bound.is_none() && self.manifest.is_some() {
            return Found::NotInitialized;
        }
        let slot = look_up(&mut self.routes.borrow_mut(), bound);
        let instance_id = bound.map(str::to_owned);
        match slot {
            Some(slot) => Found::Slot { slot, instance_id },
            None => Found::None { instance_id },
        }
    }
}

impl<F: Fs> ServerCtl for Ctl<F> {
    async fn bind(&self, instance_id: &str) -> Result<Binding, SlotError> {
        self.check_open()?;
        let manifest = self.manifest.as_ref();
        let manifest = manifest.expect("a standalone server has no internal port");
        manifest.set_instance_id(instance_id).await
    }

    /// As Go's `updateShardAssignment`. The assignments of a standalone server aren't logged, as
    /// Go's, which has them from the start.
    fn assign(&self, assignments: ShardAssignments) -> Result<(), SlotError> {
        self.check_open()?;
        let assignments = if self.manifest.is_none() {
            Assignments::standalone(assignments)
        } else {
            if tracing::enabled!(tracing::Level::DEBUG) {
                let assignments = Logged(&assignments);
                tracing::debug!(?assignments, "Update shard assignments.");
            } else {
                tracing::info!("Update shard assignments.");
            }
            Assignments::from(assignments)
        };
        let assignments = Arc::new(assignments);
        self.latest.update(Arc::clone(&assignments));
        self.assignments.publish(assignments);
        Ok(())
    }

    fn find_shard(&self, shard: i64) -> Found {
        self.found(|routes, _| routes.get(shard))
    }

    fn find_or_assign_shard(&self, shard: i64, instance_id: Option<&str>) -> Found {
        self.found(|routes, bound| {
            if instance_id == bound && !self.closing.get() {
                return Some(routes.assign(shard, &self.leaders));
            }
            routes.get(shard)
        })
    }

    fn remove_shard(&self, shard: i64) {
        self.routes.borrow_mut().remove(shard);
    }

    fn close(&self) {
        self.closing.set(true);
        self.latest.close();
    }
}

impl<F: Fs> fmt::Debug for Ctl<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ctl")
            .field("closing", &self.closing.get())
            .field("routes", &self.routes)
            .finish_non_exhaustive()
    }
}

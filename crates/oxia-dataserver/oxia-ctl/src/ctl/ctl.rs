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

//! What the ctl slot does with each message.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::sync::Arc;

use grpc_compio::routing::SlotId;
use oxia_async::Publisher;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use roble::Fs;
use tokio::sync::oneshot;

use super::route_table::RouteTable;
use crate::assignments::{Assignments, generate_assignments};
use crate::error::CtlError;
use crate::manifest::Manifest;
use crate::messages::{Found, StandaloneShards, ToCtl, ToData};

#[cfg(test)]
#[path = "../test/ctl/ctl.rs"]
mod tests;

/// What the ctl slot has: which data slot has each shard, the instance that the server is bound
/// to, and whether it closes.
pub struct Ctl<F: Fs> {
    /// Whether the server closes: nothing changes any more.
    closing: Cell<bool>,
    routes: RefCell<RouteTable>,
    /// The instance that the server is bound to. None in a standalone server.
    manifest: Option<Manifest<F>>,
    /// The latest assignments, which the data slots watch.
    assignments: Publisher<Arc<Assignments>>,
}

impl<F: Fs> Ctl<F> {
    /// The ctl of a server of `data_slots`, with its `manifest`, if
    /// it isn't standalone, which gives them the `assignments`. The instance that the
    /// `MANIFEST` has counts as the handshake: a server that starts again serves at once.
    pub fn new(
        data_slots: usize,
        manifest: Option<Manifest<F>>,
        assignments: Publisher<Arc<Assignments>>,
    ) -> Self {
        Ctl {
            closing: Cell::new(false),
            routes: RefCell::new(RouteTable::new(data_slots)),
            manifest,
            assignments,
        }
    }

    /// Does what `message` asks, and tells the data slots of it with `mail`, which goes on once
    /// the slot has the message, or has stopped, as the server closes.
    ///
    /// The changes of the server wait here, for the disk or for the mailbox of
    /// a data slot, and so have one order. No data slot waits for this one as
    /// it handles a message.
    pub async fn handle(&self, message: ToCtl, mail: impl AsyncFn(SlotId, ToData)) {
        // Whoever asked may be gone, and no longer wait for the reply
        match message {
            ToCtl::Find {
                shard,
                may_open,
                instance_id,
                reply,
            } => {
                let _ = reply.send(self.find_shard(shard, may_open, instance_id.as_deref()));
            }
            // Every data slot has heard of it before the next message can
            // give the shard a slot again
            ToCtl::Left { shard } => {
                self.routes.borrow_mut().remove(shard);
                self.mail_all(&mail, || ToData::Left { shard }).await;
            }
            ToCtl::Assign { assignments, reply } => {
                let _ = reply.send(self.assign(*assignments));
            }
            ToCtl::Lead { shards, reply } => {
                let _ = reply.send(self.lead_standalone(shards, &mail).await);
            }
            ToCtl::Bind { instance_id, reply } => {
                let _ = reply.send(self.bind(&instance_id).await);
            }
        }
    }

    /// Changes nothing from now on: the server closes.
    pub fn close(&self) {
        self.closing.set(true);
    }

    /// Where `shard` is, for the call that a data slot has. If no slot has
    /// it, and the call opens it (`may_open`), it goes to the slot with the
    /// fewest shards: only a call of the server's own instance, `instance_id`,
    /// changes anything.
    fn find_shard(&self, shard: i64, may_open: bool, instance_id: Option<&str>) -> Found {
        let bound = self.manifest.as_ref().and_then(Manifest::instance_id);
        if bound.is_none() && self.manifest.is_some() {
            return Found::NotInitialized;
        }
        let mut routes = self.routes.borrow_mut();
        let may_assign = may_open && !self.closing.get() && instance_id == bound;
        let slot = if may_assign {
            Some(routes.assign(shard))
        } else {
            routes.get(shard)
        };
        let instance_id = bound.map(str::to_owned);
        match slot {
            Some(slot) => Found::Slot { slot, instance_id },
            None => Found::None { instance_id },
        }
    }

    /// Gives the data slots a new version of the assignments, as Go's
    /// `updateShardAssignment`. Those of a standalone server aren't logged, as Go's, which has
    /// them from the start.
    fn assign(&self, assignments: ShardAssignments) -> Result<(), CtlError> {
        self.check_open()?;
        let assignments = if self.manifest.is_none() {
            Assignments::standalone(assignments)
        } else {
            let assignments = Assignments::from(assignments);
            if tracing::enabled!(tracing::Level::DEBUG) {
                tracing::debug!(?assignments, "Update shard assignments.");
            } else {
                tracing::info!("Update shard assignments.");
            }
            assignments
        };
        self.assignments.publish(Arc::new(assignments));
        Ok(())
    }

    async fn mail_all(&self, mail: &impl AsyncFn(SlotId, ToData), message: impl Fn() -> ToData) {
        let data_slots = self.routes.borrow().slots();
        for data_slot in data_slots {
            mail(data_slot, message()).await;
        }
    }

    /// Binds the server. The data slots hear of the instance with the answer
    /// to their first question.
    async fn bind(&self, instance_id: &str) -> Result<bool, CtlError> {
        self.check_open()?;
        let manifest = self.manifest.as_ref();
        let manifest = manifest.expect("a standalone server has no internal port");
        manifest.set_instance_id(instance_id).await
    }

    fn check_open(&self) -> Result<(), CtlError> {
        if self.closing.get() {
            return Err(CtlError::Closing);
        }
        Ok(())
    }

    /// Stands in for the coordinator of a standalone server: gives each data slot its part of
    /// the `shards`, evenly, has it lead them, and then gives the slots the assignments, which
    /// their public port waits for. It is temporary: once the coordinator is written in Rust, a
    /// standalone server embeds it, and this goes, with [`ToData::Lead`].
    ///
    /// # Errors
    ///
    /// The first failure of a slot to lead one of its shards.
    async fn lead_standalone(
        &self,
        shards: StandaloneShards,
        mail: &impl AsyncFn(SlotId, ToData),
    ) -> Result<(), CtlError> {
        let count = shards.count.max(1);
        let data_slots = self.routes.borrow().slots();
        let mut assigned: Vec<_> = data_slots.map(|slot| (slot, Vec::new())).collect();
        for shard in 0..i64::from(count) {
            let owner = self.routes.borrow_mut().assign(shard);
            assigned[owner.index()].1.push(shard);
        }
        let mut answers = Vec::with_capacity(assigned.len());
        for (data_slot, led) in assigned {
            let (reply, answer) = oneshot::channel();
            let lead = ToData::Lead {
                shards: led,
                key_sorting: shards.key_sorting,
                notifications_enabled: shards.notifications_enabled,
                reply,
            };
            mail(data_slot, lead).await;
            answers.push(answer);
        }
        for answer in answers {
            answer.await.map_err(|_| CtlError::SlotStopped)??;
        }
        self.assign(generate_assignments(count, shards.key_sorting))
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

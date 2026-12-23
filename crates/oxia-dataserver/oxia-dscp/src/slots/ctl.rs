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
use std::cell::{Cell, RefCell};
use std::fmt;
use std::marker::PhantomData;

use grpc_compio::server::{Bridged, Mailbox, SlotContext};
use oxia_dsapi::assignment::Assignments;
use oxia_dsapi::messages::{Found, SlotStatus, ToCtl, ToData};
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_dsdp::slots::DataSlot;
use oxia_error::ProtocolError;
use roble::Fs;

use super::messages::{Bound, CtlMessage};
use super::route_table::RouteTable;
use crate::manifest::Manifest;

#[cfg(test)]
#[path = "../test/slots/ctl.rs"]
mod tests;

/// The data slot at the other side of the bridge.
pub type Data<F, R> = DataSlot<F, R, CtlSlot<F, R>>;

/// The ctl slot: which data slot has each shard, the instance that the
/// server is bound to, and the assignments that the data slots get.
pub struct CtlSlot<F: Fs, R> {
    status: Cell<SlotStatus>,
    pub(super) routes: RefCell<RouteTable>,
    /// The instance that the server is bound to, which a standalone server has
    /// none of.
    manifest: Option<Manifest<F>>,
    /// The type of the calls of the data slots' leaders, which the bridge
    /// names.
    rpc: PhantomData<fn() -> R>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> CtlSlot<F, R> {
    /// The ctl slot of a server of `data_slots`, with its `manifest`, if
    /// it isn't standalone. The instance that the `MANIFEST` has counts as
    /// the handshake: a server that starts again serves at once.
    pub fn new(data_slots: usize, manifest: Option<Manifest<F>>) -> Self {
        let status = match &manifest {
            Some(manifest) if manifest.instance_id().is_none() => SlotStatus::Pending,
            _ => SlotStatus::Serving,
        };
        CtlSlot {
            status: Cell::new(status),
            routes: RefCell::new(RouteTable::new(data_slots)),
            manifest,
            rpc: PhantomData,
        }
    }

    /// The instance that the server is bound to, if it is.
    pub fn instance_id(&self) -> Option<&str> {
        self.manifest.as_ref()?.instance_id()
    }

    /// Where `shard` is, for the call that a data slot has. If no slot has
    /// it, and the call opens it (`may_open`), it goes to the slot with the
    /// fewest shards: only a call of the server's own instance, `instance_id`,
    /// changes anything.
    fn find_shard(&self, shard: i64, may_open: bool, instance_id: Option<&str>) -> Found {
        if self.status.get() == SlotStatus::Pending {
            return Found::NotInitialized;
        }
        let bound = self.instance_id();
        let mut routes = self.routes.borrow_mut();
        let slot = match routes.get(shard) {
            Some(slot) => Some(slot),
            None if may_open
                && self.status.get() == SlotStatus::Serving
                && instance_id == bound =>
            {
                Some(routes.assign(shard))
            }
            None => None,
        };
        let instance_id = bound.map(str::to_owned);
        match slot {
            Some(slot) => Found::Slot { slot, instance_id },
            None => Found::None { instance_id },
        }
    }

    /// Mails `assignments` to every data slot.
    pub(super) async fn publish(&self, slot_ctx: &SlotContext<Self>, assignments: &Assignments) {
        let message = || ToData::Assignments(Box::new(assignments.clone()));
        self.mail_all(slot_ctx, message).await;
    }

    async fn mail_all(&self, slot_ctx: &SlotContext<Self>, message: impl Fn() -> ToData) {
        let data_slots = self.routes.borrow().slots();
        for data_slot in data_slots {
            let mailbox = slot_ctx.bridge().mailbox(data_slot);
            // Fails for a slot that has stopped, as the server closes
            let _ = mailbox.mail(message()).await;
        }
    }

    /// As Go's `updateShardAssignment`.
    async fn assign(
        &self,
        slot_ctx: &SlotContext<Self>,
        assignments: Assignments,
    ) -> Result<(), ProtocolError> {
        self.check_open()?;
        if tracing::enabled!(tracing::Level::DEBUG) {
            tracing::debug!(?assignments, "Update shard assignments.");
        } else {
            tracing::info!("Update shard assignments.");
        }
        self.publish(slot_ctx, &assignments).await;
        Ok(())
    }

    /// Binds the server. The data slots hear of the instance with the answer
    /// to their first question.
    async fn bind(&self, instance_id: &str) -> Result<Bound, ProtocolError> {
        self.check_open()?;
        let manifest = self.manifest.as_ref();
        let manifest = manifest.expect("a standalone server has no internal port");
        let bound = manifest.set_instance_id(instance_id).await;
        if manifest.instance_id().is_some() && self.status.get() == SlotStatus::Pending {
            self.status.set(SlotStatus::Serving);
        }
        Ok(bound)
    }

    fn check_open(&self) -> Result<(), ProtocolError> {
        match self.status.get() {
            SlotStatus::Closing => Err(ProtocolError::ResourceUnavailable),
            SlotStatus::Pending | SlotStatus::Serving => Ok(()),
        }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Mailbox for CtlSlot<F, R> {
    type Message = CtlMessage;

    /// The changes of the server wait here, for the disk or for the mailbox of
    /// a data slot, and so have one order. No data slot waits for this one as
    /// it handles a message.
    async fn on_message(&self, slot_ctx: &SlotContext<Self>, message: CtlMessage) {
        // Whoever asked may be gone, and no longer wait for the reply
        match message {
            CtlMessage::Data(ToCtl::Find {
                shard,
                may_open,
                instance_id,
                reply,
            }) => {
                let _ = reply.send(self.find_shard(shard, may_open, instance_id.as_deref()));
            }
            CtlMessage::Data(ToCtl::Left { shard }) => {
                self.routes.borrow_mut().remove(shard);
                self.mail_all(slot_ctx, || ToData::Left { shard }).await;
            }
            CtlMessage::Assign { assignments, reply } => {
                let _ = reply.send(self.assign(slot_ctx, *assignments).await);
            }
            CtlMessage::Lead { shards, reply } => {
                let _ = reply.send(self.lead_standalone(slot_ctx, shards).await);
            }
            CtlMessage::Bind { instance_id, reply } => {
                let _ = reply.send(self.bind(&instance_id).await);
            }
        }
    }

    /// Changes nothing from now on.
    async fn on_shutdown(&self, _: &SlotContext<Self>) {
        self.status.set(SlotStatus::Closing);
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Bridged for CtlSlot<F, R> {
    type Peer = DataSlot<F, R, Self>;
}

impl<F: Fs, R> fmt::Debug for CtlSlot<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CtlSlot")
            .field("status", &self.status.get())
            .field("routes", &self.routes)
            .finish_non_exhaustive()
    }
}

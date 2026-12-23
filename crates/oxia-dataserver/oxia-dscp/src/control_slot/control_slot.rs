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
use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::server::{Bridged, Mailbox, SlotContext};
use oxia_dsdp::assignment::{Assignments, ShardAssignmentsDispatcher};
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_dsdp::slot::{DataSlot, Found, SlotStatus, ToControl, ToData};
use oxia_error::{ProtocolError, Status};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_stream::method::decode_status;
use roble::Fs;
use tokio::sync::oneshot;

use super::messages::{Bound, ControlMessage};
use super::route_table::RouteTable;
use crate::manifest::Manifest;
use crate::no_shard::Coordinated;

#[cfg(test)]
#[path = "../test/control_slot/control_slot.rs"]
mod tests;

/// The data slot at the other side of the bridge.
pub type Data<F, R> = DataSlot<F, R, ControlSlot<F, R>>;

/// The control slot: which data slot has each shard, the instance that the
/// server is bound to, and the assignments that the data slots get.
pub struct ControlSlot<F: Fs, R> {
    status: Cell<SlotStatus>,
    pub(super) routes: RefCell<RouteTable>,
    /// The instance that the server is bound to, which a standalone server has
    /// none of.
    manifest: Option<Manifest<F>>,
    /// The slot's own copy of the assignments, whose close ends the streams
    /// of the coordinator.
    assignments: ShardAssignmentsDispatcher,
    /// The type of the calls of the data slots' leaders, which the bridge
    /// names.
    rpc: PhantomData<fn() -> R>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ControlSlot<F, R> {
    /// The control slot of a server of `data_slots`, with its `manifest`, if
    /// it isn't standalone. The instance that the `MANIFEST` has counts as
    /// the handshake: a server that starts again serves at once.
    pub fn new(data_slots: usize, manifest: Option<Manifest<F>>) -> Self {
        let status = match &manifest {
            Some(manifest) if manifest.instance_id().is_none() => SlotStatus::Pending,
            _ => SlotStatus::Serving,
        };
        ControlSlot {
            status: Cell::new(status),
            routes: RefCell::new(RouteTable::new(data_slots)),
            manifest,
            assignments: ShardAssignmentsDispatcher::new(),
            rpc: PhantomData,
        }
    }

    /// The slot's own copy of the assignments.
    pub fn assignments(&self) -> &ShardAssignmentsDispatcher {
        &self.assignments
    }

    /// The instance that the server is bound to, if it is.
    pub fn instance_id(&self) -> Option<&str> {
        self.manifest.as_ref()?.instance_id()
    }

    /// Where `shard` is, for the call that a data slot has. If no slot has
    /// it, and the call opens it (`may_open`), it goes to the slot with the
    /// fewest shards: only a call of the server's own instance, `instance_id`,
    /// changes anything.
    fn find(&self, shard: i64, may_open: bool, instance_id: Option<&str>) -> Found {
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
        let data_slots = self.routes.borrow().slots();
        for data_slot in data_slots {
            let mailbox = slot_ctx.bridge().mailbox(data_slot);
            let message = ToData::Assignments(Box::new(assignments.clone()));
            // Fails for a slot that has stopped, as the server closes
            let _ = mailbox.mail(message).await;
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
        self.assignments.update(Rc::new(assignments));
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

/// What the coordinator asks of the server, which mails it to the control slot,
/// where its calls run.
#[derive(Debug)]
pub struct Coordinator<'a, F: Fs + 'static, R: ReplicationRpc + 'static>(
    pub &'a SlotContext<ControlSlot<F, R>>,
);

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Coordinator<'_, F, R> {
    async fn ask<T>(
        &self,
        message: impl FnOnce(oneshot::Sender<Result<T, ProtocolError>>) -> ControlMessage,
    ) -> Result<T, ProtocolError> {
        let (reply, answer) = oneshot::channel();
        // Fails, as the answer then does, if the slot has stopped
        let _ = self.0.mailbox(self.0.id()).mail(message(reply)).await;
        answer
            .await
            .unwrap_or(Err(ProtocolError::ResourceUnavailable))
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Coordinated for Coordinator<'_, F, R> {
    async fn assign(&self, message: Bytes) -> Result<(), Status> {
        let message = ShardAssignments::decode_from_slice(&message).map_err(decode_status)?;
        let assignments = Box::new(Assignments::from(message));
        let asked = self.ask(|reply| ControlMessage::Assign { assignments, reply });
        Ok(asked.await?)
    }

    async fn bind(&self, instance_id: &str) -> Result<Bound, ProtocolError> {
        let instance_id = instance_id.to_owned();
        self.ask(|reply| ControlMessage::Bind { instance_id, reply })
            .await
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Mailbox for ControlSlot<F, R> {
    type Message = ControlMessage;

    /// The changes of the server wait here, for the disk or for the mailbox of
    /// a data slot, and so have one order. No data slot waits for this one as
    /// it handles a message.
    async fn on_message(&self, slot_ctx: &SlotContext<Self>, message: ControlMessage) {
        // Whoever asked may be gone, and no longer wait for the reply
        match message {
            ControlMessage::Data(ToControl::Find {
                shard,
                may_open,
                instance_id,
                reply,
            }) => {
                let _ = reply.send(self.find(shard, may_open, instance_id.as_deref()));
            }
            ControlMessage::Data(ToControl::Left { shard }) => {
                self.routes.borrow_mut().remove(shard);
            }
            ControlMessage::Assign { assignments, reply } => {
                let _ = reply.send(self.assign(slot_ctx, *assignments).await);
            }
            ControlMessage::Bind { instance_id, reply } => {
                let _ = reply.send(self.bind(&instance_id).await);
            }
        }
    }

    /// Changes nothing from now on, and ends the streams of the coordinator,
    /// which came in through a port of the data slots: that port then closes.
    async fn on_shutdown(&self, _: &SlotContext<Self>) {
        self.status.set(SlotStatus::Closing);
        self.assignments.close();
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Bridged for ControlSlot<F, R> {
    type Peer = DataSlot<F, R, Self>;
}

impl<F: Fs, R> fmt::Debug for ControlSlot<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlSlot")
            .field("status", &self.status.get())
            .field("routes", &self.routes)
            .finish_non_exhaustive()
    }
}

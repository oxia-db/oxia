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
use std::cell::{Cell, RefCell};
use std::fmt;
use std::marker::PhantomData;
use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::routing::SlotId;
use grpc_compio::server::{Bridged, Mailbox, SlotContext};
use oxia_dscp::assignment::{Assignments, ShardAssignmentsDispatcher};
use oxia_dscp::manifest::{Manifest, ManifestError};
use oxia_dscp::no_shard::Coordinated;
use oxia_error::{ProtocolError, Status};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_stream::method::decode_status;
use roble::Fs;
use tokio::sync::Mutex;

use super::dp_slot::DpSlot;
use super::messages::{Found, SlotStatus, ToCp, ToDp};
use super::route_table::RouteTable;
use super::shards::Shard;

#[cfg(test)]
#[path = "../test/slots/cp_slot.rs"]
mod tests;

/// The control slot: which data slot has each shard, the instance that the
/// server is bound to, and the assignments that the data slots get.
pub(crate) struct CpSlot<S, F: Fs> {
    status: Cell<SlotStatus>,
    pub(super) routes: RefCell<RouteTable>,
    /// How many data slots the server has.
    pub(super) data_slots: u32,
    /// The instance of the `MANIFEST`, once the disk has it.
    instance_id: RefCell<Option<String>>,
    /// The turn of the changes of the server, a handshake or a version of the
    /// assignments, one at a time, with the `MANIFEST`, which a standalone
    /// server has none of. Two coordinators may call at once, as one takes
    /// over from the other.
    turn: Mutex<Option<Manifest<F>>>,
    /// The slot's own copy of the assignments, whose close ends the streams
    /// of the coordinator.
    assignments: ShardAssignmentsDispatcher,
    shard: PhantomData<fn() -> S>,
}

impl<S: Shard, F: Fs + 'static> CpSlot<S, F> {
    /// The control slot of a server of `data_slots`, with its `manifest`, if
    /// it isn't standalone. The instance that the `MANIFEST` has counts as
    /// the handshake: a server that starts again serves at once.
    pub(crate) fn new(data_slots: u32, manifest: Option<Manifest<F>>) -> Self {
        let instance_id = manifest.as_ref().and_then(|manifest| {
            let instance_id = manifest.instance_id();
            instance_id.map(str::to_owned)
        });
        let status = if instance_id.is_some() || manifest.is_none() {
            SlotStatus::Serving
        } else {
            SlotStatus::Pending
        };
        CpSlot {
            status: Cell::new(status),
            routes: RefCell::new(RouteTable::new(data_slots)),
            data_slots,
            instance_id: RefCell::new(instance_id),
            turn: Mutex::new(manifest),
            assignments: ShardAssignmentsDispatcher::new(),
            shard: PhantomData,
        }
    }

    pub(crate) fn assignments(&self) -> &ShardAssignmentsDispatcher {
        &self.assignments
    }

    /// The instance that the server is bound to, if it is.
    pub(crate) fn instance_id(&self) -> Option<String> {
        self.instance_id.borrow().clone()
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
                && instance_id == bound.as_deref() =>
            {
                Some(routes.assign(shard))
            }
            None => None,
        };
        match slot {
            Some(slot) => Found::Slot {
                slot,
                instance_id: bound,
            },
            None => Found::None { instance_id: bound },
        }
    }

    /// Mails `assignments` to every data slot.
    pub(super) async fn publish(&self, slot: &SlotContext<Self>, assignments: &Assignments) {
        for data_slot in 0..self.data_slots {
            let mailbox = slot.bridge().mailbox(SlotId::new(data_slot));
            let message = ToDp::Assignments(Box::new(assignments.clone()));
            // Fails for a slot that has stopped, as the server closes
            let _ = mailbox.mail(message).await;
        }
    }

    fn check_open(&self) -> Result<(), ProtocolError> {
        match self.status.get() {
            SlotStatus::Closing => Err(ProtocolError::ResourceUnavailable),
            SlotStatus::Pending | SlotStatus::Serving => Ok(()),
        }
    }
}

/// What the coordinator asks of the server, on its control slot.
pub(crate) struct Control<'a, S: Shard, F: Fs + 'static>(pub(crate) &'a SlotContext<CpSlot<S, F>>);

impl<S: Shard, F: Fs + 'static> Coordinated for Control<'_, S, F> {
    /// As Go's `updateShardAssignment`.
    async fn assign(&self, message: Bytes) -> Result<(), Status> {
        let control = self.0.local();
        let _turn = control.turn.lock().await;
        control.check_open()?;
        let message = ShardAssignments::decode_from_slice(&message).map_err(decode_status)?;
        let assignments = Assignments::from(message);
        if tracing::enabled!(tracing::Level::DEBUG) {
            tracing::debug!(?assignments, "Update shard assignments.");
        } else {
            tracing::info!("Update shard assignments.");
        }
        control.publish(self.0, &assignments).await;
        control.assignments.update(Rc::new(assignments));
        Ok(())
    }

    /// The data slots hear of the instance with the answer to their first
    /// question.
    async fn bind(&self, instance_id: &str) -> Result<Result<bool, ManifestError>, ProtocolError> {
        let control = self.0.local();
        let mut turn = control.turn.lock().await;
        control.check_open()?;
        let manifest = turn
            .as_mut()
            .expect("a standalone server has no internal port");
        let bound = manifest.set_instance_id(instance_id).await;
        let on_disk = manifest.instance_id().map(str::to_owned);
        if on_disk.is_some() && control.status.get() == SlotStatus::Pending {
            control.status.set(SlotStatus::Serving);
        }
        control.instance_id.replace(on_disk);
        Ok(bound)
    }
}

impl<S: Shard, F: Fs + 'static> Mailbox for CpSlot<S, F> {
    type Message = ToCp;

    async fn on_message(&self, _: &SlotContext<Self>, message: ToCp) {
        match message {
            ToCp::Find {
                shard,
                may_open,
                instance_id,
                reply,
            } => {
                // The call may have ended, and no longer wait
                let _ = reply.send(self.find(shard, may_open, instance_id.as_deref()));
            }
            ToCp::Left { shard } => self.routes.borrow_mut().remove(shard),
        }
    }

    /// Changes nothing from now on, and ends the streams of the coordinator,
    /// which came in through a port of the data slots: that port then closes.
    async fn on_shutdown(&self, _: &SlotContext<Self>) {
        self.status.set(SlotStatus::Closing);
        self.assignments.close();
    }
}

impl<S: Shard, F: Fs + 'static> Bridged for CpSlot<S, F> {
    type Peer = DpSlot<S, F>;
}

impl<S, F: Fs> fmt::Debug for CpSlot<S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CpSlot")
            .field("status", &self.status.get())
            .field("routes", &self.routes)
            .finish_non_exhaustive()
    }
}

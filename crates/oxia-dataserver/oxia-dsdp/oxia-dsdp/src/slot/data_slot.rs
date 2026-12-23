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
use std::cell::{Cell, OnceCell};
use std::fmt;
use std::marker::PhantomData;
use std::rc::Rc;

use grpc_compio::routing::SlotId;
use grpc_compio::server::{Bridged, Mailbox, SlotContext};
use roble::Fs;
use tokio::sync::oneshot;

use super::messages::{Found, SlotStatus, ToControl, ToData};
use super::standalone;
use crate::assignment::ShardAssignmentsDispatcher;
use crate::controller::shard_director::ShardDirector;
use crate::rpc::rpc_provider::ReplicationRpc;

#[cfg(test)]
#[path = "../test/slot/data_slot.rs"]
mod tests;

/// The control slot at the other side of the bridge of a [`DataSlot`]. It is in
/// the control plane, which this crate doesn't know.
pub trait ControlPeer: Mailbox<Message: From<ToControl>> {}

impl<C: Mailbox<Message: From<ToControl>>> ControlPeer for C {}

/// The id of the instance that the server is bound to, as a data slot knows
/// it, once it does.
pub type InstanceId = Rc<OnceCell<String>>;

/// A data slot: the shards that run there, and what their calls need.
pub struct DataSlot<F: Fs + 'static, R: ReplicationRpc + 'static, C> {
    status: Cell<SlotStatus>,
    director: Rc<ShardDirector<F, R>>,
    /// The slot's copy of the assignments.
    assignments: Rc<ShardAssignmentsDispatcher>,
    /// The instance that the control slot named with its answers: a slot can't
    /// have a shard before it has asked.
    instance_id: InstanceId,
    /// The type of the control slot, which the bridge names.
    control: PhantomData<fn() -> C>,
}

impl<F, R, C> DataSlot<F, R, C>
where
    F: Fs + 'static,
    R: ReplicationRpc + 'static,
    C: ControlPeer + Bridged<Peer = Self>,
{
    /// The data slot whose shards `director` runs. The slot keeps the
    /// `assignments` and the `instance_id` that they read up to date.
    pub fn new(
        director: Rc<ShardDirector<F, R>>,
        assignments: Rc<ShardAssignmentsDispatcher>,
        instance_id: InstanceId,
    ) -> Self {
        DataSlot {
            status: Cell::new(SlotStatus::Pending),
            director,
            assignments,
            instance_id,
            control: PhantomData,
        }
    }

    /// The shards that the slot runs.
    pub fn director(&self) -> &Rc<ShardDirector<F, R>> {
        &self.director
    }

    /// The slot's copy of the assignments.
    pub fn assignments(&self) -> &Rc<ShardAssignmentsDispatcher> {
        &self.assignments
    }

    /// The instance that the server is bound to, if the slot knows it.
    pub fn instance_id(&self) -> Option<&str> {
        self.instance_id.get().map(String::as_str)
    }

    /// What the slot does with its calls.
    pub fn status(&self) -> SlotStatus {
        self.status.get()
    }

    /// Asks the control slot which slot has `shard`, for a call on the slot
    /// of `slot_ctx`. A call that opens the shard (`may_open`), of the
    /// instance `instance_id`, has the shard assigned to a slot, and made here
    /// if it is this one.
    ///
    /// None if no slot has the shard, or if nothing can say, as the server
    /// closes or isn't bound yet: the slot then refuses the call.
    pub async fn find(
        slot_ctx: &SlotContext<Self>,
        shard: i64,
        may_open: bool,
        instance_id: Option<String>,
    ) -> Option<SlotId> {
        let director = &slot_ctx.local().director;
        loop {
            let deleted = director.deleted();
            let owner = Self::ask(slot_ctx, shard, may_open, instance_id.clone()).await?;
            if owner != slot_ctx.id() {
                return Some(owner);
            }
            // The answer waited for this task to run: look here again. From
            // here on, nothing waits
            if director.get(shard).is_some() {
                return Some(owner);
            }
            if director.deleted() != deleted {
                // The shard may have left since the control slot answered
                continue;
            }
            if may_open {
                director.get_or_create(shard)?;
            }
            return Some(owner);
        }
    }

    async fn ask(
        slot_ctx: &SlotContext<Self>,
        shard: i64,
        may_open: bool,
        instance_id: Option<String>,
    ) -> Option<SlotId> {
        let (reply, answer) = oneshot::channel();
        let question = ToControl::Find {
            shard,
            may_open,
            instance_id,
            reply,
        };
        let control = slot_ctx.bridge().mailbox(SlotId::new(0));
        let found = match control.mail(question.into()).await {
            Ok(()) => answer.await.ok(),
            Err(_) => None,
        };
        let state = slot_ctx.local();
        let Some(found) = found else {
            // The control slot has stopped, and so the server stops
            state.status.set(SlotStatus::Closing);
            return None;
        };
        match found {
            Found::Slot { slot, instance_id } => {
                state.learn(instance_id);
                Some(slot)
            }
            Found::None { instance_id } => {
                state.learn(instance_id);
                None
            }
            Found::NotInitialized => None,
        }
    }

    /// Takes `shard`, whose files are deleted, off its slot, once the control
    /// slot has heard of it: a call that opens the shard again may go to
    /// another slot. Until then, the calls for it still find it here, and it
    /// refuses them.
    ///
    /// The other way round, a call in between would ask the control slot,
    /// hear that the shard is here, and make it again, while the control slot
    /// then gives it to another slot too.
    pub async fn leave(slot_ctx: &SlotContext<Self>, shard: i64) {
        let control = slot_ctx.bridge().mailbox(SlotId::new(0));
        // Fails only once the control slot has stopped, and so the server
        let _ = control.mail(ToControl::Left { shard }.into()).await;
        slot_ctx.local().director.remove(shard);
    }

    /// Keeps the instance of the server, which never changes once it has one.
    /// A standalone server has none.
    fn learn(&self, instance_id: Option<String>) {
        if let Some(instance_id) = instance_id {
            let _ = self.instance_id.set(instance_id);
        }
        if self.status.get() == SlotStatus::Pending {
            self.status.set(SlotStatus::Serving);
        }
    }
}

impl<F, R, C> Mailbox for DataSlot<F, R, C>
where
    F: Fs + 'static,
    R: ReplicationRpc + 'static,
    C: ControlPeer + Bridged<Peer = Self>,
{
    type Message = ToData;

    async fn on_message(&self, _: &SlotContext<Self>, message: ToData) {
        match message {
            ToData::Assignments(assignments) => self.assignments.update(Rc::new(*assignments)),
            ToData::Lead {
                shards,
                config,
                reply,
            } => {
                let led = standalone::lead(&self.director, shards, &config).await;
                // The control slot may have stopped
                let _ = reply.send(led);
            }
        }
    }

    /// Refuses the calls from now on, ends the streams of the assignments and
    /// the watches of the health, and closes the shards, which ends their
    /// calls: the ports then wait for the few calls left.
    async fn on_shutdown(&self, _: &SlotContext<Self>) {
        self.status.set(SlotStatus::Closing);
        self.assignments.close();
        self.director.close().await;
    }

    /// Closes the connections to the followers, last, as Go's server closes
    /// its `ReplicationRpcProvider`.
    async fn stop(&self, _: &SlotContext<Self>) {
        // A standalone server that failed to start has shards left
        self.director.close().await;
        self.director.rpc().close().await;
    }
}

impl<F, R, C> Bridged for DataSlot<F, R, C>
where
    F: Fs + 'static,
    R: ReplicationRpc + 'static,
    C: ControlPeer + Bridged<Peer = Self>,
{
    type Peer = C;
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static, C> fmt::Debug for DataSlot<F, R, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataSlot")
            .field("status", &self.status.get())
            .finish_non_exhaustive()
    }
}

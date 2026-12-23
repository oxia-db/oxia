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
use std::fmt;
use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use grpc_compio::routing::SlotId;
use grpc_compio::server::{Bridged, Mailbox, MailboxRef, SlotContext};
use oxia_dscp::assignment::ShardAssignmentsDispatcher;
use oxia_rt::Runtime;
use roble::Fs;
use tokio::sync::{Notify, oneshot};

use super::cp_slot::CpSlot;
use super::messages::{Found, SlotStatus, ToCp, ToDp};
use super::shards::{Shard, Shards};
use super::standalone::{CloseShared, Lead};

#[cfg(test)]
#[path = "../test/slots/dp_slot.rs"]
mod tests;

/// The id of the instance that the server is bound to, as a data slot knows
/// it, once it does.
pub(crate) type InstanceId = Rc<OnceCell<String>>;

/// Whether a task of a slot has panicked: a shard may be half-updated, and
/// nothing closes in order any more.
#[derive(Debug, Default)]
pub(crate) struct Crash {
    crashed: Cell<bool>,
    changed: Notify,
}

impl Crash {
    pub(crate) fn set(&self) {
        self.crashed.set(true);
        self.changed.notify_waiters();
    }
}

/// A data slot: the shards that run there, and what their calls need.
///
/// `F` is the filesystem of the control slot at the other side of the bridge.
pub(crate) struct DpSlot<S, F> {
    runtime: Runtime,
    crash: Rc<Crash>,
    status: Cell<SlotStatus>,
    shards: Rc<Shards<S>>,
    /// The slot's copy of the assignments.
    assignments: Rc<ShardAssignmentsDispatcher>,
    /// The instance that the control slot named with its answers: a slot can't
    /// have a shard before it has asked.
    instance_id: InstanceId,
    control: Rc<OnceCell<MailboxRef<ToCp>>>,
    /// Whether the control slot didn't answer the last question, as it has
    /// stopped.
    control_gone: Cell<bool>,
    /// What leads a shard, in a standalone server.
    lead: Option<Rc<Lead<S>>>,
    /// What closes what the shards share, once the servers have stopped.
    close: RefCell<Option<CloseShared>>,
    fs: std::marker::PhantomData<fn() -> F>,
}

/// What makes a data slot.
pub(crate) struct DpParts<S> {
    pub(crate) new_shard: Box<dyn Fn(i64, super::Entry<S>) -> S>,
    pub(crate) close: Option<CloseShared>,
    pub(crate) lead: Option<Lead<S>>,
}

impl<S: Shard, F: Fs + 'static> DpSlot<S, F> {
    /// The data slot of `runtime`, which tells `crash` of the panics of its
    /// tasks, and whose shards `parts` make. They read
    /// `assignments` and `instance_id`, which the slot keeps up to date.
    pub(crate) fn new(
        runtime: Runtime,
        crash: Rc<Crash>,
        assignments: Rc<ShardAssignmentsDispatcher>,
        instance_id: InstanceId,
        parts: DpParts<S>,
    ) -> Self {
        let control = Rc::<OnceCell<_>>::default();
        DpSlot {
            runtime,
            crash,
            status: Cell::new(SlotStatus::Pending),
            shards: Shards::new(Rc::clone(&control), parts.new_shard),
            assignments,
            instance_id,
            control,
            control_gone: Cell::new(false),
            lead: parts.lead.map(Rc::new),
            close: RefCell::new(parts.close),
            fs: std::marker::PhantomData,
        }
    }

    /// Gives the slot the mailbox of the control slot, at the other side of
    /// the bridge of `slot`, which is this one. The slot's servers do it as
    /// they start.
    pub(crate) fn connect(&self, slot: &SlotContext<Self>) {
        self.control
            .get_or_init(|| slot.bridge().mailbox(SlotId::new(0)));
    }

    pub(crate) fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    pub(crate) fn shards(&self) -> &Rc<Shards<S>> {
        &self.shards
    }

    pub(crate) fn assignments(&self) -> &Rc<ShardAssignmentsDispatcher> {
        &self.assignments
    }

    /// The instance that the server is bound to, if the slot knows it.
    pub(crate) fn instance_id(&self) -> Option<&str> {
        self.instance_id.get().map(String::as_str)
    }

    pub(crate) fn status(&self) -> SlotStatus {
        self.status.get()
    }

    /// Whether a call for a shard that the slot doesn't have can't tell where
    /// the shard is: the server closes, or its control slot has stopped.
    pub(crate) fn is_unavailable(&self) -> bool {
        self.status.get() == SlotStatus::Closing || self.control_gone.get()
    }

    /// Asks the control slot which slot has `shard`, for a call that the slot
    /// accepted, or that came to it from another. A call that opens the shard
    /// (`may_open`), of the instance `instance_id`, has the shard assigned to
    /// a slot, and made here if it is this one, `me`.
    ///
    /// None if no slot has the shard, or if nothing can say: the slot then
    /// refuses the call.
    pub(crate) async fn find(
        &self,
        me: SlotId,
        shard: i64,
        may_open: bool,
        instance_id: Option<String>,
    ) -> Option<SlotId> {
        loop {
            let deleted = self.shards.deleted();
            let slot = self.ask(shard, may_open, instance_id.clone()).await?;
            if slot != me {
                return Some(slot);
            }
            // The answer waited for this task to run: look here again. From
            // here on, nothing waits
            if self.shards.get(shard).is_some() {
                return Some(me);
            }
            if self.shards.deleted() != deleted {
                // The shard may have left since the control slot answered
                continue;
            }
            if may_open {
                self.shards.get_or_create(shard)?;
            }
            return Some(me);
        }
    }

    async fn ask(&self, shard: i64, may_open: bool, instance_id: Option<String>) -> Option<SlotId> {
        let (reply, answer) = oneshot::channel();
        let question = ToCp::Find {
            shard,
            may_open,
            instance_id,
            reply,
        };
        let control = self.control.get().expect("a slot that serves is connected");
        let found = match control.mail(question).await {
            Ok(()) => answer.await.ok(),
            Err(_) => None,
        };
        // A control slot that stopped doesn't start again
        self.control_gone.set(found.is_none());
        match found? {
            Found::Slot { slot, instance_id } => {
                self.learn(instance_id);
                Some(slot)
            }
            Found::None { instance_id } => {
                self.learn(instance_id);
                None
            }
            Found::NotInitialized => None,
        }
    }

    /// Keeps the instance of the server, which never changes once it has one.
    fn learn(&self, instance_id: Option<String>) {
        if let Some(instance_id) = instance_id {
            let _ = self.instance_id.set(instance_id);
        }
        if self.status.get() == SlotStatus::Pending {
            self.status.set(SlotStatus::Serving);
        }
    }
}

impl<S: Shard, F: Fs + 'static> Mailbox for DpSlot<S, F> {
    type Message = ToDp;

    async fn on_message(&self, _: &SlotContext<Self>, message: ToDp) {
        match message {
            ToDp::Assignments(assignments) => self.assignments.update(Rc::new(*assignments)),
            ToDp::Lead {
                shards,
                config,
                reply,
            } => {
                let lead = self.lead.as_ref().expect("a standalone server leads");
                let (lead, own) = (Rc::clone(lead), Rc::clone(&self.shards));
                // A task: opening a shard takes a while
                let leading = async move {
                    let led = super::standalone::lead(&own, shards, &config, &*lead).await;
                    // The control slot may have stopped
                    let _ = reply.send(led);
                };
                self.runtime.spawn(leading).detach();
            }
        }
    }

    /// Refuses the calls from now on, ends the streams of the assignments and
    /// the watches of the health, and closes the shards, which ends their
    /// calls: the ports then wait for the few calls left.
    async fn on_shutdown(&self, _: &SlotContext<Self>) {
        self.status.set(SlotStatus::Closing);
        self.assignments.close();
        if self.crash.crashed.get() {
            return;
        }
        let mut closing = pin!(self.runtime.watched(self.shards.close()));
        let mut crashed = pin!(self.crash.changed.notified());
        poll_fn(|cx| {
            if closing.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            // Every slot then stops at once
            assert!(crashed.as_mut().poll(cx).is_pending(), "a task panicked");
            Poll::Pending
        })
        .await;
    }

    /// Closes what the shards shared, last. A standalone server that failed to
    /// start its shards never served, and has the others to close.
    async fn stop(&self, _: &SlotContext<Self>) {
        if self.lead.is_some() && !self.assignments.initialized() {
            self.shards.close().await;
        }
        let close = self.close.take();
        if let Some(close) = close {
            close().await;
        }
    }
}

impl<S: Shard, F: Fs + 'static> Bridged for DpSlot<S, F> {
    type Peer = CpSlot<S, F>;
}

impl<S, F> fmt::Debug for DpSlot<S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DpSlot")
            .field("status", &self.status.get())
            .field("shards", &self.shards)
            .finish_non_exhaustive()
    }
}

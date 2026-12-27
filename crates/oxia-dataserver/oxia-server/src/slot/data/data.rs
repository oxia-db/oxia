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

//! A data slot: its state, made from its configuration, and its mailbox.

use std::cell::{Cell, OnceCell, RefCell};
use std::collections::BTreeMap;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use fanwal::{Buffer, Permits};
use grpc_compio::routing::SlotId;
use grpc_compio::server::{Bridged, Mailbox, SlotContext};
use oxia_async::{CancellationToken, DropGuard, Tasks};
use oxia_ctl::error::CtlError;
use oxia_ctl::{Found, SlotAssignments};
use oxia_db::{Factory, FactoryConfig};
use oxia_metrics as metric;
use oxia_shard::replication::ReplicationProvider;
use oxia_shard::{Director, DirectorConfig, LogConfig, ShardDirector};
use roble::Fs;
use tokio::sync::oneshot;

use super::initial_shards::lead_shards;
use super::{DataSlotConfig, ToData};
use crate::slot::{CtlSlot, ToCtl};

#[cfg(test)]
#[path = "../../test/slot/data/data.rs"]
mod tests;

/// What a data slot does with the calls that it gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SlotStatus {
    /// It knows no instance that the server is bound to: it asks the ctl slot,
    /// which waits for a handshake.
    Pending,
    /// It serves every call.
    Serving,
    /// The server closes: it refuses the calls.
    Closing,
}

/// A shard that no server has.
const NO_SHARD: i64 = i64::MIN;

/// The ctl slot, the only one of its set.
const CTL_SLOT: SlotId = SlotId::new(0);

/// The id of the instance that the server is bound to, as a data slot knows
/// it, once it does.
type InstanceId = Rc<OnceCell<String>>;

/// A data slot: the shards that run there, and what their calls need.
pub(crate) struct DataSlot<D: ShardDirector> {
    /// What the slot runs beside its calls, in a child of the context of the server.
    tasks: Rc<Tasks>,
    /// Cancels the context of the server as the slot ends, whatever ends it. Not the one of the
    /// tasks: a cancel doesn't reach the parent, and the end of a slot ends the whole server.
    _guard: DropGuard,
    status: Cell<SlotStatus>,
    director: Rc<D>,
    /// The latest assignments that the slot has heard of.
    assignments: Rc<SlotAssignments>,
    /// The instance that the ctl slot named with its answers: a slot can't
    /// have a shard before it has asked.
    instance_id: InstanceId,
    /// The slots of the shards that the ctl slot said to be on others, which
    /// saves the calls for them a question.
    others: RefCell<BTreeMap<i64, SlotId>>,
    /// How many times the slot heard that a shard left its slot: as it forgets one of its own,
    /// and from the ctl slot, whichever slot had it. An answer of the ctl slot that waited
    /// meanwhile may be old.
    left: Cell<u64>,
}

impl<F: Fs + Clone + 'static, R: ReplicationProvider + 'static> DataSlot<Director<F, R>> {
    /// A data slot that starts from `config`, on its own thread, in the context
    /// `server_ctx` of the server: it has no shard, and follows the assignments from now on, until
    /// its context ends.
    pub(crate) fn new(server_ctx: CancellationToken, config: &DataSlotConfig<F, R>) -> Self {
        let tasks = Rc::new(Tasks::new(server_ctx.child_token()));
        let instance_id = InstanceId::default();
        let known = Rc::clone(&instance_id);
        let instance = Box::new(move || known.get().cloned().unwrap_or_default());
        let replication_provider = config.replication_provider_factory.make(instance);
        let director = Rc::new(Director::new(director_config(config, replication_provider)));
        let assignments = Rc::new(SlotAssignments::new());
        let (followed, latest) = (Rc::clone(&assignments), config.assignments.clone());
        let ctx = tasks.ctx().clone();
        tasks.spawn(async move {
            ctx.run_until_cancelled(followed.follow(latest)).await;
        });
        DataSlot {
            tasks,
            _guard: server_ctx.drop_guard(),
            status: Cell::new(SlotStatus::Pending),
            director,
            assignments,
            instance_id,
            others: RefCell::default(),
            left: Cell::new(0),
        }
    }
}

impl<D: ShardDirector + 'static> DataSlot<D> {
    /// The shards that the slot runs.
    pub(crate) fn director(&self) -> &Rc<D> {
        &self.director
    }

    /// What the slot runs beside its calls, whose end it waits for as it stops.
    pub(crate) fn tasks(&self) -> &Rc<Tasks> {
        &self.tasks
    }

    /// The latest assignments that the slot has heard of.
    pub(crate) fn assignments(&self) -> &Rc<SlotAssignments> {
        &self.assignments
    }

    /// The instance that the server is bound to, if the slot knows it.
    pub(crate) fn instance_id(&self) -> Option<&str> {
        self.instance_id.get().map(String::as_str)
    }

    /// What the slot does with its calls.
    pub(crate) fn status(&self) -> SlotStatus {
        self.status.get()
    }

    /// Whether the server closes, as far as the slot knows.
    pub(crate) fn is_closing(&self) -> bool {
        self.status() == SlotStatus::Closing
    }

    /// The slot that has `shard`, as far as the slot of `slot_ctx` knows without asking: itself, or
    /// another one that it [asked for](Self::find_slot) already.
    pub(crate) fn recall_slot(slot_ctx: &SlotContext<Self>, shard: i64) -> Option<SlotId> {
        let state = slot_ctx.local();
        if state.director.get(shard, None).is_ok() {
            return Some(slot_ctx.id());
        }
        state.others.borrow().get(&shard).copied()
    }

    /// Asks the ctl slot which slot has `shard`, for a call on the slot
    /// of `slot_ctx`. A call that opens the shard (`may_open`), of the
    /// instance `instance_id`, has the shard assigned to a slot, and made here
    /// if it is this one.
    ///
    /// None if no slot has the shard, or if nothing can say, as the server
    /// closes or isn't bound yet: the slot then refuses the call.
    pub(crate) async fn find_slot(
        slot_ctx: &SlotContext<Self>,
        shard: i64,
        may_open: bool,
        instance_id: Option<String>,
    ) -> Option<SlotId> {
        let state = slot_ctx.local();
        let director = &state.director;
        loop {
            let left = state.left.get();
            let owner = Self::locate(slot_ctx, shard, may_open, instance_id.clone()).await?;
            // The answer waited for this task to run: the shard may have left its slot since
            let is_old = state.left.get() != left;
            if owner != slot_ctx.id() {
                if !is_old {
                    state.others.borrow_mut().insert(shard, owner);
                }
                return Some(owner);
            }
            // Look here again. From here on, nothing waits
            if director.get(shard, None).is_ok() {
                return Some(owner);
            }
            if is_old {
                continue;
            }
            if may_open {
                director.get_or_create(shard).ok()?;
            }
            return Some(owner);
        }
    }

    /// The instance that the server is bound to, if it is: asked of the ctl slot
    /// by the first call that needs it.
    pub(crate) async fn fetch_instance_id(slot_ctx: &SlotContext<Self>) -> Option<&str> {
        let state = slot_ctx.local();
        if state.status() == SlotStatus::Pending {
            // The answer comes with it, whatever the shard
            Self::locate(slot_ctx, NO_SHARD, false, None).await;
        }
        state.instance_id()
    }

    /// The slot that the ctl slot says to have `shard`, as [`find_slot`](Self::find_slot) asks.
    /// The slot learns the instance of the server from the answer.
    async fn locate(
        slot_ctx: &SlotContext<Self>,
        shard: i64,
        may_open: bool,
        instance_id: Option<String>,
    ) -> Option<SlotId> {
        let found = Self::ask_ctl(slot_ctx, |reply| ToCtl::Find {
            shard,
            may_open,
            instance_id,
            reply,
        });
        let found = found.await;
        let state = slot_ctx.local();
        match found {
            Ok(Found::Slot { slot, instance_id }) => {
                state.learn_instance_id(instance_id);
                Some(slot)
            }
            Ok(Found::None { instance_id }) => {
                state.learn_instance_id(instance_id);
                None
            }
            Ok(Found::NotInitialized) => None,
            // The ctl slot has stopped, and so the server stops
            Err(_) => {
                state.status.set(SlotStatus::Closing);
                None
            }
        }
    }

    /// The answer of the ctl slot to the message that `ask` makes, with what takes the answer.
    ///
    /// # Errors
    ///
    /// [`CtlError::Closing`] once the ctl slot has stopped, and so the server.
    pub(crate) async fn ask_ctl<T>(
        slot_ctx: &SlotContext<Self>,
        ask: impl FnOnce(oneshot::Sender<T>) -> ToCtl,
    ) -> Result<T, CtlError> {
        let (reply, answer) = oneshot::channel();
        let ctl = slot_ctx.bridge().mailbox(CTL_SLOT);
        // Fails, as the answer then does, if the ctl slot has stopped
        let _ = ctl.mail(ask(reply)).await;
        answer.await.map_err(|_| CtlError::Closing)
    }

    /// Takes `shard`, whose files are deleted, off its slot, once the ctl
    /// slot has heard of it: a call that opens the shard again may go to
    /// another slot. Until then, the calls for it still find it here, and it
    /// refuses them.
    ///
    /// The other way round, a call in between would ask the ctl slot,
    /// hear that the shard is here, and make it again, while the ctl slot
    /// then gives it to another slot too.
    pub(crate) async fn release_shard(slot_ctx: &SlotContext<Self>, shard: i64) {
        let ctl = slot_ctx.bridge().mailbox(CTL_SLOT);
        // Fails only once the ctl slot has stopped, and so the server
        let _ = ctl.mail(ToCtl::Left { shard }).await;
        let state = slot_ctx.local();
        state.director.remove(shard);
        // Not only once the ctl slot says so: until then, a call that waits with the answer that
        // the shard is here would make it again
        state.count_left();
    }

    /// Notes that a shard left its slot.
    fn count_left(&self) {
        self.left.set(self.left.get() + 1);
    }

    /// Keeps the instance of the server, which never changes once it has one.
    /// One that has initial shards has none.
    fn learn_instance_id(&self, instance_id: Option<String>) {
        if let Some(instance_id) = instance_id {
            let _ = self.instance_id.set(instance_id);
        }
        if self.status.get() == SlotStatus::Pending {
            self.status.set(SlotStatus::Serving);
        }
    }
}

impl<D: ShardDirector + 'static> Mailbox for DataSlot<D> {
    type Message = ToData;

    async fn on_message(&self, _: &SlotContext<Self>, message: ToData) {
        match message {
            ToData::Left { shard } => {
                self.count_left();
                self.others.borrow_mut().remove(&shard);
            }
            ToData::Lead {
                shards,
                initial_shards,
                reply,
            } => {
                let leading = lead_shards(&*self.director, shards, initial_shards);
                // A start that is cancelled doesn't wait for the shards that still open: the
                // stop of the slot closes them
                if let Some(led) = self.tasks.ctx().run_until_cancelled(leading).await {
                    // The ctl slot may have stopped
                    let _ = reply.send(led);
                }
            }
        }
    }

    /// Refuses the calls from now on, ends the streams of the assignments and
    /// the watches of the health, and closes the shards, which ends their
    /// calls: the ports then give the few calls left a moment to end.
    async fn on_shutdown(&self, _: &SlotContext<Self>) {
        self.status.set(SlotStatus::Closing);
        self.assignments.close();
        self.director.close().await;
    }

    /// Closes the shards that are left, as the initial ones of a server
    /// that failed to start, then waits for the tasks of the slot.
    async fn stop(&self, _: &SlotContext<Self>) {
        self.director.close().await;
        self.tasks.close().await;
    }
}

impl<D: ShardDirector + 'static> Bridged for DataSlot<D> {
    type Peer = CtlSlot<D>;
}

impl<D: ShardDirector + 'static> fmt::Debug for DataSlot<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataSlot")
            .field("status", &self.status.get())
            .finish_non_exhaustive()
    }
}

/// What the director of a data slot is made from, whose leaders call their
/// followers through `replication_provider`.
fn director_config<F: Fs + Clone + 'static, R: ReplicationProvider + 'static>(
    config: &DataSlotConfig<F, R>,
    replication_provider: Rc<R>,
) -> DirectorConfig<F, R> {
    let storage = &config.storage;
    let cache_size_mb = usize::try_from(storage.database.read_cache_size_mb).unwrap_or(0);
    let databases = FactoryConfig {
        data_dir: storage.database.dir.clone(),
        cache_size_mb: (cache_size_mb / config.data_slots).max(1),
        notifications_retention: storage.notification.retention.to_duration(),
        meter_provider: Some(Arc::new(metric::meter_provider().clone())),
        ..FactoryConfig::default()
    };
    DirectorConfig {
        databases: Rc::new(Factory::new(config.fs.clone(), databases)),
        log_config: LogConfig {
            base_dir: storage.wal.dir.clone(),
            ..LogConfig::default()
        },
        log_buffer: slot_buffer(&config.log_buffer_permits),
        replication_provider,
        checksum_interval: config.checksum_interval,
    }
}

/// The buffer of the logs of a data slot, over the server's `log_buffer_permits`: with
/// the minimum that fanwal reserves for it when the permits have room, and
/// none otherwise.
fn slot_buffer(log_buffer_permits: &Permits) -> Buffer {
    match Buffer::new(log_buffer_permits) {
        Ok(buffer) => buffer,
        Err(error) => {
            tracing::warn!(%error, "The wal cache is too small to reserve memory for each slot");
            Buffer::builder(log_buffer_permits)
                .min(0)
                .build()
                .expect("a buffer without a minimum takes nothing from its permits")
        }
    }
}

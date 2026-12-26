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
use oxia_async::{CancellationToken, DropGuard};
use oxia_ctl::Found;
use oxia_ctl::error::CtlError;
use oxia_db::{Factory, FactoryConfig};
use oxia_metrics as metric;
use oxia_rt::Runtime;
use oxia_shard::rpc::ReplicationRpc;
use oxia_shard::{Director, DirectorConfig, LogConfig, ShardDirector};
use roble::Fs;
use tokio::sync::oneshot;

use super::standalone::lead_shards;
use super::{CtlSlot, ShardAssignmentsDispatcher, SlotConfig, ToCtl, ToData};

#[cfg(test)]
#[path = "../test/slot/data.rs"]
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
    /// The context of the server, which a task of the slot that panics cancels.
    ctx: CancellationToken,
    /// Cancels it as the slot ends, whatever ends it.
    _guard: DropGuard,
    /// Runs the tasks of the slot: those of its shards, and of their handlers.
    runtime: Runtime,
    status: Cell<SlotStatus>,
    director: Rc<D>,
    /// The latest assignments that the slot has heard of.
    assignments: Rc<ShardAssignmentsDispatcher>,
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

impl<F: Fs + Clone + 'static, R: ReplicationRpc + 'static> DataSlot<Director<F, R>> {
    /// A data slot that starts from `config`, on its own thread, in the context `ctx` of the
    /// server: it has no shard, and follows the assignments from now on.
    pub(crate) fn new(ctx: CancellationToken, config: &SlotConfig<F, R>) -> Self {
        let runtime = Runtime::new(ctx.clone(), Arc::clone(&config.panicked));
        let instance_id = InstanceId::default();
        let known = Rc::clone(&instance_id);
        let rpc = (config.new_rpc)(Box::new(move || known.get().cloned().unwrap_or_default()));
        let director = Rc::new(Director::new(director_config(config, &runtime, rpc)));
        let assignments = Rc::new(ShardAssignmentsDispatcher::new());
        let (followed, latest) = (Rc::clone(&assignments), config.assignments.clone());
        let follow = async move { followed.follow(latest).await };
        runtime.spawn(follow).detach();
        DataSlot {
            _guard: ctx.clone().drop_guard(),
            ctx,
            runtime,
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
    /// What runs the tasks of the slot.
    pub(crate) fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// The shards that the slot runs.
    pub(crate) fn director(&self) -> &Rc<D> {
        &self.director
    }

    /// The latest assignments that the slot has heard of.
    pub(crate) fn assignments(&self) -> &Rc<ShardAssignmentsDispatcher> {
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

    /// The other slot that has `shard`, if the slot has asked for it already.
    pub(crate) fn recall_slot(&self, shard: i64) -> Option<SlotId> {
        self.others.borrow().get(&shard).copied()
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
    /// A standalone server has none.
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
                standalone,
                reply,
            } => {
                let leading = lead_shards(&*self.director, shards, standalone);
                // A start that is cancelled doesn't wait for the shards that still open: the
                // stop of the slot closes them
                if let Some(led) = self.ctx.run_until_cancelled(leading).await {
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

    /// Closes the shards that are left, as those of a standalone server that
    /// failed to start.
    async fn stop(&self, _: &SlotContext<Self>) {
        self.director.close().await;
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

/// What the director of the data slot of `runtime` is made from, whose leaders call their
/// followers through `rpc`.
fn director_config<F: Fs + Clone + 'static, R: ReplicationRpc + 'static>(
    config: &SlotConfig<F, R>,
    runtime: &Runtime,
    rpc: Rc<R>,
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
        runtime: runtime.clone(),
        databases: Rc::new(Factory::new(config.fs.clone(), runtime.clone(), databases)),
        log_config: LogConfig {
            base_dir: storage.wal.dir.clone(),
            ..LogConfig::default()
        },
        log_buffer: slot_buffer(&config.permits),
        rpc,
        checksum_interval: config.checksum_interval,
    }
}

/// The buffer of the logs of a data slot, over the server's `permits`: with
/// the minimum that fanwal reserves for it when the permits have room, and
/// none otherwise.
fn slot_buffer(permits: &Permits) -> Buffer {
    match Buffer::new(permits) {
        Ok(buffer) => buffer,
        Err(error) => {
            tracing::warn!(%error, "The wal cache is too small to reserve memory for each slot");
            Buffer::builder(permits)
                .min(0)
                .build()
                .expect("a buffer without a minimum takes nothing from its permits")
        }
    }
}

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

//! A data slot: its state, what makes it from the options, and its mailbox.

use std::cell::{Cell, OnceCell, RefCell};
use std::collections::BTreeMap;
use std::fmt;
use std::future::pending;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;

use fanwal::{Buffer, Permits};
use grpc_compio::routing::SlotId;
use grpc_compio::server::{Bridged, Mailbox, SlotContext};
use oxia_async::Watch;
use oxia_ctl::error::CtlError;
use oxia_ctl::{Assignments, Found, ToCtl, ToData};
use oxia_db::kvstore::{self, StoreEnv};
use oxia_metrics as metric;
use oxia_proto::replication::Feature;
use oxia_rt::Runtime;
use oxia_shard::error::ShardError;
use oxia_shard::rpc::ReplicationRpc;
use oxia_shard::term::{Leadership, TermConfig};
use oxia_shard::wal::WalOptions;
use oxia_shard::{Director, DirectorConfig, ShardDirector};
use roble::Fs;
use tokio::sync::oneshot;

use super::Data;
use crate::assignment::ShardAssignmentsDispatcher;
use crate::option::Options;
use crate::service::key_encoder;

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

/// The id of the instance that the server is bound to, as a data slot knows
/// it, once it does.
pub(crate) type InstanceId = Rc<OnceCell<String>>;

/// A data slot: the shards that run there, and what their calls need.
pub(crate) struct DataSlot<F: Fs + 'static, R: ReplicationRpc + 'static, C> {
    /// Runs the tasks of the slot: those of its shards, and of their handlers.
    runtime: Runtime,
    status: Cell<SlotStatus>,
    director: Rc<Director<F, R>>,
    /// The latest assignments that the slot has heard of.
    assignments: Rc<ShardAssignmentsDispatcher>,
    /// The instance that the ctl slot named with its answers: a slot can't
    /// have a shard before it has asked.
    instance_id: InstanceId,
    /// The slots of the shards that the ctl slot said to be on others, which
    /// saves the calls for them a question.
    others: RefCell<BTreeMap<i64, SlotId>>,
    /// How many shards the ctl slot said to have left their slots: an answer
    /// that waited meanwhile may be old, and isn't kept.
    left: Cell<u64>,
    /// The type of the ctl slot, which the bridge names.
    ctl: PhantomData<fn() -> C>,
}

impl<F, R, C> DataSlot<F, R, C>
where
    F: Fs + 'static,
    R: ReplicationRpc + 'static,
    C: Mailbox<Message = ToCtl> + Bridged<Peer = Self>,
{
    /// The data slot of `runtime`, whose shards `director` runs. The slot follows the `latest`
    /// assignments, and keeps the `instance_id` that the shards read up to date.
    pub(crate) fn new(
        runtime: Runtime,
        director: Rc<Director<F, R>>,
        latest: Watch<Arc<Assignments>>,
        instance_id: InstanceId,
    ) -> Self {
        let assignments = Rc::new(ShardAssignmentsDispatcher::new());
        let followed = Rc::clone(&assignments);
        let follow = async move { followed.follow(latest).await };
        runtime.spawn(follow).detach();
        DataSlot {
            runtime,
            status: Cell::new(SlotStatus::Pending),
            director,
            assignments,
            instance_id,
            others: RefCell::default(),
            left: Cell::new(0),
            ctl: PhantomData,
        }
    }

    /// What runs the tasks of the slot.
    pub(crate) fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// The shards that the slot runs.
    pub(crate) fn director(&self) -> &Rc<Director<F, R>> {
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
            let (removed, left) = (director.removed(), state.left.get());
            let owner = Self::ask_ctl(slot_ctx, shard, may_open, instance_id.clone()).await?;
            if owner != slot_ctx.id() {
                if state.left.get() == left {
                    state.others.borrow_mut().insert(shard, owner);
                }
                return Some(owner);
            }
            // The answer waited for this task to run: look here again. From
            // here on, nothing waits
            if director.get(shard).is_ok() {
                return Some(owner);
            }
            if director.removed() != removed {
                // The shard may have left since the ctl slot answered
                continue;
            }
            if may_open {
                director.create(shard).ok()?;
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
            Self::ask_ctl(slot_ctx, NO_SHARD, false, None).await;
        }
        state.instance_id()
    }

    async fn ask_ctl(
        slot_ctx: &SlotContext<Self>,
        shard: i64,
        may_open: bool,
        instance_id: Option<String>,
    ) -> Option<SlotId> {
        let (reply, answer) = oneshot::channel();
        let question = ToCtl::Find {
            shard,
            may_open,
            instance_id,
            reply,
        };
        let ctl = slot_ctx.bridge().mailbox(SlotId::new(0));
        // Fails, as the answer then does, if the ctl slot has stopped
        let _ = ctl.mail(question).await;
        let state = slot_ctx.local();
        let Ok(found) = answer.await else {
            // The ctl slot has stopped, and so the server stops
            state.status.set(SlotStatus::Closing);
            return None;
        };
        match found {
            Found::Slot { slot, instance_id } => {
                state.learn_instance_id(instance_id);
                Some(slot)
            }
            Found::None { instance_id } => {
                state.learn_instance_id(instance_id);
                None
            }
            Found::NotInitialized => None,
        }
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
        let ctl = slot_ctx.bridge().mailbox(SlotId::new(0));
        // Fails only once the ctl slot has stopped, and so the server
        let _ = ctl.mail(ToCtl::Left { shard }).await;
        slot_ctx.local().director.remove(shard);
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

impl<F, R, C> Mailbox for DataSlot<F, R, C>
where
    F: Fs + 'static,
    R: ReplicationRpc + 'static,
    C: Mailbox<Message = ToCtl> + Bridged<Peer = Self>,
{
    type Message = ToData;

    async fn on_message(&self, _: &SlotContext<Self>, message: ToData) {
        match message {
            ToData::Left { shard } => {
                self.left.set(self.left.get() + 1);
                self.others.borrow_mut().remove(&shard);
            }
            ToData::Lead {
                shards,
                key_sorting,
                notifications_enabled,
                reply,
            } => {
                let config = TermConfig {
                    notifications_enabled,
                    key_sorting: key_encoder(key_sorting.into()),
                    features: Vec::new(),
                };
                let led = lead_shards(&*self.director, shards, &config).await;
                // The ctl slot may have stopped
                let _ = reply.send(led);
            }
        }
    }

    /// Refuses the calls from now on, ends the streams of the assignments and
    /// the watches of the health, and closes the shards, which ends their
    /// calls, and then the connections to the followers: the ports then wait
    /// for the few calls left.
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

impl<F, R, C> Bridged for DataSlot<F, R, C>
where
    F: Fs + 'static,
    R: ReplicationRpc + 'static,
    C: Mailbox<Message = ToCtl> + Bridged<Peer = Self>,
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

/// Makes on a data slot the provider through which its leaders call their followers: from
/// the slot's runtime, and a function that gives the id of the instance that the server is
/// bound to, empty until the slot knows it.
pub(crate) type NewRpc<R> = Box<dyn Fn(&Runtime, Box<dyn Fn() -> String>) -> Rc<R> + Send + Sync>;

/// Makes the state of each data slot of a server.
pub(crate) struct SlotFactory<F, R> {
    options: Options,
    /// Where the databases and the logs are.
    fs: F,
    new_rpc: NewRpc<R>,
    /// The memory that the logs of the server cache their entries in, which the slots share.
    permits: Permits,
    /// The assignments that the ctl gives, which each slot follows.
    assignments: Watch<Arc<Assignments>>,
}

impl<F: Fs + Clone + 'static, R: ReplicationRpc + 'static> SlotFactory<F, R> {
    pub(crate) fn new(
        options: Options,
        fs: F,
        new_rpc: NewRpc<R>,
        assignments: Watch<Arc<Assignments>>,
    ) -> Self {
        let cache_size_mb = usize::try_from(options.storage.wal.cache_size_mb).unwrap_or(0);
        SlotFactory {
            permits: Permits::new(cache_size_mb.saturating_mul(1024 * 1024)),
            options,
            fs,
            new_rpc,
            assignments,
        }
    }

    /// The state of the data slot of `runtime`.
    pub(crate) fn build(&self, runtime: Runtime) -> Data<F, R> {
        let instance_id = InstanceId::default();
        let known = Rc::clone(&instance_id);
        let rpc = (self.new_rpc)(
            &runtime,
            Box::new(move || known.get().cloned().unwrap_or_default()),
        );
        let director = Rc::new(Director::new(self.director_config(&runtime, rpc)));
        DataSlot::new(runtime, director, self.assignments.clone(), instance_id)
    }

    /// The configuration of the director of the data slot of `runtime`, whose leaders call
    /// their followers through `rpc`.
    fn director_config(&self, runtime: &Runtime, rpc: Rc<R>) -> DirectorConfig<F, R> {
        let storage = &self.options.storage;
        let cache_size_mb = usize::try_from(storage.database.read_cache_size_mb).unwrap_or(0);
        let kv_factory = kvstore::Factory::new(
            StoreEnv::new(self.fs.clone(), runtime.clone()),
            kvstore::FactoryOptions {
                data_dir: storage.database.dir.clone(),
                cache_size_mb: (cache_size_mb / self.options.server.cores()).max(1),
                // The log of the shard holds the writes
                use_wal: false,
                sync_data: false,
            },
        )
        .notifications_retention(storage.notification.retention.to_duration())
        .meter_provider(Arc::new(metric::meter_provider().clone()));
        let checksum_interval = self.options.scheduler.checksum.interval.to_duration();
        DirectorConfig {
            runtime: runtime.clone(),
            kv_factory: Rc::new(kv_factory),
            wal_options: WalOptions {
                base_dir: storage.wal.dir.clone(),
                ..WalOptions::default()
            },
            wal_buffer: slot_buffer(&self.permits),
            rpc,
            checksum_interval: (!checksum_interval.is_zero()).then_some(checksum_interval),
        }
    }
}

/// The buffer of the logs of a data slot, over the server's `permits`: with
/// the minimum that fanwal reserves for it when the permits have room, and
/// none otherwise.
fn slot_buffer(permits: &Permits) -> Buffer {
    match Buffer::new(permits) {
        Ok(buffer) => buffer,
        Err(error) => {
            tracing::warn!(%error, "The wal cache is too small to reserve memory for each core");
            Buffer::builder(permits)
                .min(0)
                .build()
                .expect("a buffer without a minimum takes nothing from its permits")
        }
    }
}

/// The namespace of the shards of a standalone server.
const NAMESPACE: &str = "default";

/// The features that a standalone server enables on its shards, as Go's: those
/// that are safe on one node, without those of a cluster, such as the
/// checksums of the databases.
const FEATURES: [Feature; 10] = [
    Feature::FEATURE_SECONDARY_INDEX_NAME_VALIDATION,
    Feature::FEATURE_ORDERED_WRITES,
    Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP,
    Feature::FEATURE_SEQUENCE_LAST_KEY_SEPARATOR,
    Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING,
    Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS,
    Feature::FEATURE_SEQUENCE_KEY_VALIDATION,
    Feature::FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED,
    Feature::FEATURE_RANGE_END_INCLUSIVE,
    Feature::FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION,
];

/// Leads `shards` on the slot of `director`, in their order, each in a new
/// term with `config`, as Go's `initializeShards`, until one fails.
async fn lead_shards(
    director: &impl ShardDirector,
    shards: Vec<i64>,
    config: &TermConfig,
) -> Result<(), CtlError> {
    for shard in shards {
        let led = lead_shard(director, shard, config).await;
        led.map_err(|error| CtlError::Lead {
            shard,
            source: error.into(),
        })?;
    }
    Ok(())
}

/// The term is the one after the shard's, with a replication factor of one and
/// the features of [`FEATURES`].
async fn lead_shard(
    director: &impl ShardDirector,
    shard: i64,
    config: &TermConfig,
) -> Result<(), ShardError> {
    let shard = director.create(shard)?;
    let term = shard.open(NAMESPACE, config.key_sorting).await?;
    let term = term.wrapping_add(1);
    shard.new_term(NAMESPACE, term, Some(config)).await?;
    let leadership = Leadership {
        term,
        replication_factor: 1,
        followers: Vec::new(),
        features_supported: FEATURES.iter().map(|&feature| feature.into()).collect(),
    };
    let led = shard.become_leader(NAMESPACE, &leadership, pending());
    led.await
}

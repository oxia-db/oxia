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

//! The ctl slot of the server.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use grpc_compio::routing::SlotId;
use grpc_compio::server::{Bridged, Mailbox, SlotContext};
use oxia_async::{CancellationToken, DropGuard, Publisher, Tasks};
use oxia_config::DataServerConfig;
use oxia_proto::io::oxia::proto::v1::{NamespaceShardsAssignment, ShardAssignments};
use oxia_shard::{LeaderCount, ShardDirector, ShardReader};
use tokio::sync::Mutex;

use super::config::watch_config;
use super::initial_shards::lead_initial_shards;
use super::manifest::{Binding, Manifest};
use super::route_table::RouteTable;
use super::{Found, ToCtl};
use crate::assignments::{Assignments, SlotAssignments};
use crate::error::SlotError;
use crate::instance::ServerInstance;
use crate::{DataSlot, ToData};

#[cfg(test)]
#[path = "../test/ctl/ctl.rs"]
mod tests;

/// The file system of the shards of `D`, the directors of the data slots, which the `MANIFEST` is
/// on too.
pub(super) type FsOf<D> = <<D as ShardDirector>::Shard as ShardReader>::Fs;

/// The slot that changes the whole server: the instance that it is bound to, the assignments, and
/// the data slot of each shard. It tells the data slots what they need to hear of its changes. It
/// serves the calls for the whole server too (`CtlService`), and the health checks
/// (`HealthService`). The data slots expect it to be the slot 0 of its set. It follows the file of
/// the configuration too, whose changes are those of the whole server.
///
/// It knows nothing of the shards but their slot, and how many of each slot lead.
pub struct CtlSlot<D: ShardDirector> {
    /// What the slot runs beside its messages, in a child of the context of the server. Once that
    /// context ends, the server closes: it is bound no more, and its assignments stay.
    tasks: Tasks,
    /// Cancels the context of the server as the slot ends, whatever ends it. Not the one of the
    /// tasks: a cancel doesn't reach the parent, and the end of a slot ends the whole server.
    _guard: DropGuard,
    routes: RefCell<RouteTable>,
    /// How many shards of each data slot lead, which the slot reads as it assigns a slot.
    leaders: Arc<[LeaderCount]>,
    /// The instance that the server is bound to. None if the server has initial shards.
    manifest: Option<Manifest<FsOf<D>>>,
    /// Held by a handshake as it binds the server: two coordinators may call at once, as one takes
    /// over from the other, and the write of the `MANIFEST` waits for the disk.
    binding: Mutex<()>,
    /// Gives the data slots the latest assignments, which they watch.
    assignments: Publisher<Arc<Assignments>>,
    /// The latest of them, which the health of the server is told from.
    latest: Rc<SlotAssignments>,
}

impl<D: ShardDirector> CtlSlot<D> {
    /// The ctl slot of a server in the context `server_ctx`, with its `manifest`, if it has no initial
    /// shards. The instance that the `MANIFEST` has counts as the handshake: a server that starts
    /// again serves at once.
    ///
    /// The server has a data slot for each count of `leaders`, that of its shards that lead. The ctl
    /// slot gives them the `assignments`, and follows the file of `config` from now on, if it comes
    /// from one.
    pub(crate) fn new(
        server_ctx: CancellationToken,
        config: &DataServerConfig,
        leaders: Arc<[LeaderCount]>,
        manifest: Option<Manifest<FsOf<D>>>,
        assignments: Publisher<Arc<Assignments>>,
    ) -> Self {
        let tasks = Tasks::new(server_ctx.child_token());
        if let Some(file) = config.file() {
            let ctx = tasks.ctx().clone();
            tasks.spawn(watch_config(ctx, file.clone(), config.config().clone()));
        }
        let latest = Rc::<SlotAssignments>::default();
        let (ctx, closing) = (tasks.ctx().clone(), Rc::clone(&latest));
        // The health checks say so at once: the slot stops only after the data slots
        tasks.spawn(async move {
            ctx.cancelled().await;
            closing.close();
        });
        CtlSlot {
            tasks,
            _guard: server_ctx.drop_guard(),
            routes: RefCell::new(RouteTable::new(leaders.len())),
            leaders,
            manifest,
            binding: Mutex::new(()),
            assignments,
            latest,
        }
    }

    /// What the slot runs beside its messages, whose context ends with that of the server.
    pub(super) fn tasks(&self) -> &Tasks {
        &self.tasks
    }

    /// The latest assignments, before any data slot has them. They close as the context of the server
    /// ends.
    pub(super) fn assignments(&self) -> &Rc<SlotAssignments> {
        &self.latest
    }

    /// The data slots of the server.
    pub(super) fn data_slots(&self) -> impl Iterator<Item = SlotId> + use<D> {
        (0..).map(SlotId::new).take(self.leaders.len())
    }

    /// The instance that the server is bound to, if it is.
    fn instance_id(&self) -> Option<&str> {
        self.manifest.as_ref().and_then(Manifest::instance_id)
    }

    /// Binds the server to the instance `instance_id`, for good, one handshake at a time: once this
    /// returns, the `MANIFEST` has it.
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
    /// On a server that has initial shards, which no coordinator calls.
    pub(super) async fn bind(&self, instance_id: &str) -> Result<Binding, SlotError> {
        let _binding = self.binding.lock().await;
        self.check_open()?;
        let manifest = self.manifest.as_ref();
        let manifest = manifest.expect("a standalone server has no internal port");
        manifest.set_instance_id(instance_id).await
    }

    /// Gives the data slots, which watch them, a new version of the `assignments`, with what the
    /// calls look up in it, as Go's `updateShardAssignment`. Those of a server that has initial shards
    /// aren't logged, as Go's, which has them from the start.
    ///
    /// # Errors
    ///
    /// [`SlotError::ServerClosing`]: the server closes, and the data slots keep the version before.
    pub(super) fn assign(&self, assignments: ShardAssignments) -> Result<(), SlotError> {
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

    /// Where `shard` is.
    fn find_shard(&self, shard: i64) -> Found {
        self.found(|_| self.routes.borrow().get(shard))
    }

    /// Where `shard` is, for a call that opens it, which has it [placed](Self::place_shard) if no data
    /// slot has it. Only a call of the server's own instance does, which `instance_id` names, or None
    /// if the server has initial shards. For another, this is [`find_shard`](Self::find_shard).
    ///
    /// Even once the server closes: the data slot refuses the call then, as it does for any shard.
    fn find_or_assign_shard(&self, shard: i64, instance_id: Option<&str>) -> Found {
        self.found(|bound| {
            if instance_id == bound {
                return Some(self.place_shard(shard));
            }
            self.routes.borrow().get(shard)
        })
    }

    /// The data slot of `shard`. If none has it, it is assigned the one with the least load, of its
    /// shards and of those that lead, and stays there until it is deleted.
    pub(super) fn place_shard(&self, shard: i64) -> SlotId {
        let leaders = |slot: SlotId| self.leaders[slot.index()].get();
        self.routes.borrow_mut().assign(shard, leaders)
    }

    /// Where the shard is that `look_up` finds in the table, for the instance that the server is
    /// bound to: nowhere yet, and nothing looks, until a handshake binds it.
    fn found(&self, look_up: impl FnOnce(Option<&str>) -> Option<SlotId>) -> Found {
        let bound = self.instance_id();
        if bound.is_none() && self.manifest.is_some() {
            return Found::NotInitialized;
        }
        let instance_id = bound.map(str::to_owned);
        match look_up(bound) {
            Some(slot) => Found::Slot { slot, instance_id },
            None => Found::None { instance_id },
        }
    }

    /// Whether the server takes changes: not once its context has ended, though the slot stops only
    /// after the data slots, whose calls it still answers.
    pub(super) fn check_open(&self) -> Result<(), SlotError> {
        if self.tasks.ctx().is_cancelled() {
            return Err(SlotError::ServerClosing);
        }
        Ok(())
    }
}

impl<D: ShardDirector> fmt::Debug for CtlSlot<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CtlSlot")
            .field("closing", &self.check_open().is_err())
            .field("routes", &self.routes)
            .finish_non_exhaustive()
    }
}

impl<D: ShardDirector + 'static> Mailbox for CtlSlot<D> {
    type Message = ToCtl;

    /// The changes of the table of shards wait here for the mailbox of a data slot,
    /// and so have one order. No data slot waits for this one as
    /// it handles a message.
    async fn on_message(&self, slot_ctx: &SlotContext<Self>, message: ToCtl) {
        let mail = async |data_slot: SlotId, message| {
            // Fails for a slot that has stopped, as the server closes
            let _ = slot_ctx.bridge().mailbox(data_slot).mail(message).await;
        };
        // Whoever asked may be gone, and no longer wait for the reply
        match message {
            ToCtl::FindOrAssign {
                shard,
                may_assign,
                instance_id,
                reply,
            } => {
                let found = if may_assign {
                    self.find_or_assign_shard(shard, instance_id.as_deref())
                } else {
                    self.find_shard(shard)
                };
                let _ = reply.send(found);
            }
            // Every data slot has heard of it before the next message can
            // give the shard a slot again
            ToCtl::Left { shard } => {
                self.routes.borrow_mut().remove(shard);
                for data_slot in self.data_slots() {
                    mail(data_slot, ToData::Left { shard }).await;
                }
            }
            ToCtl::Lead { shards, reply } => {
                let _ = reply.send(lead_initial_shards(self, shards, mail).await);
            }
        }
    }

    /// Ends the streams of the coordinator and the watches of the health, which the calls that are
    /// left would wait for, if the context of the server hasn't.
    async fn on_shutdown(&self, _: &SlotContext<Self>) {
        self.tasks.ctx().cancel();
    }

    /// Ends the tasks of the slot, and waits for them.
    async fn stop(&self, _: &SlotContext<Self>) {
        self.tasks.close().await;
    }
}

impl<D: ShardDirector + 'static> ServerInstance for SlotContext<CtlSlot<D>> {
    async fn instance_id(&self) -> Option<&str> {
        self.local().instance_id()
    }

    fn is_closing(&self) -> bool {
        self.local().check_open().is_err()
    }
}

impl<D: ShardDirector + 'static> Bridged for CtlSlot<D> {
    type Peer = DataSlot<D>;
}

/// What the log of a new version is read for, in order and as text: the leader
/// of each shard of each namespace, and the authorities.
struct Logged<'a>(&'a ShardAssignments);

impl fmt::Debug for Logged<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = |bytes: &Vec<u8>| bytes.escape_ascii().to_string();
        let leaders = |namespace: &NamespaceShardsAssignment| -> BTreeMap<_, _> {
            let shards = namespace.assignments.iter();
            shards.map(|s| (s.shard, text(&s.leader))).collect()
        };
        let namespaces = self.0.namespaces.iter();
        let namespaces: BTreeMap<_, _> = namespaces.map(|(name, n)| (name, leaders(n))).collect();
        let authorities: BTreeSet<_> = self.0.allowed_authorities.iter().map(text).collect();
        f.debug_struct("Assignments")
            .field("leaders", &namespaces)
            .field("allowed_authorities", &authorities)
            .finish_non_exhaustive()
    }
}

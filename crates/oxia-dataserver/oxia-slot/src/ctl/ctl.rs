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

use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use grpc_compio::routing::SlotId;
use grpc_compio::server::{Bridged, Mailbox, SlotContext};
use oxia_async::{CancellationToken, DropGuard, Publisher, Tasks};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_server_config::DataServerConfig;
use oxia_shard::{LeaderCount, ShardDirector, ShardReader};
use tokio::sync::Mutex;

use super::ToCtl;
use super::config_watch::watch_config;
use super::initial_shards::lead_initial_shards;
use crate::assignments::{Assignments, SlotAssignments};
use crate::ctl::control::{Ctl, ServerCtl};
use crate::ctl::manifest::Binding;
use crate::ctl::manifest::Manifest;
use crate::error::SlotError;
use crate::instance::ServerInstance;
use crate::{DataSlot, ToData};

#[cfg(test)]
#[path = "../test/ctl/ctl.rs"]
mod tests;

/// The file system of the shards of `D`, the directors of the data slots, which the `MANIFEST` is
/// on too.
pub(super) type FsOf<D> = <<D as ShardDirector>::Shard as ShardReader>::Fs;

/// The slot that runs the `Ctl` of the server, and tells the data slots what they need to hear
/// of its changes. It serves the calls for the whole server too (`CtlService`), and the health checks
/// (`HealthService`). The data slots expect it to be the slot 0 of its set. It follows the file of
/// the configuration too, whose changes are those of the whole server.
pub struct CtlSlot<D: ShardDirector> {
    /// What the slot runs beside its messages, in a child of the context of the server.
    tasks: Tasks,
    /// Cancels the context of the server as the slot ends, whatever ends it. Not the one of the
    /// tasks: a cancel doesn't reach the parent, and the end of a slot ends the whole server.
    _guard: DropGuard,
    ctl: Ctl<FsOf<D>>,
    /// Held by a handshake as it binds the server: two coordinators may call at once, as one takes
    /// over from the other, and the write of the `MANIFEST` waits for the disk.
    binding: Mutex<()>,
    data_slots: usize,
}

impl<D: ShardDirector> CtlSlot<D> {
    /// The ctl slot of a server in the context `server_ctx`, with its `manifest`, if it has no initial
    /// shards. The server has a data slot for each count of `leaders`, that of its shards that lead,
    /// which the ctl slot reads as it assigns a slot. It gives them the `assignments`, and follows the
    /// file of `config` from now on, if it comes from one.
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
        let data_slots = leaders.len();
        let leaders = move |slot: SlotId| leaders[slot.index()].get();
        let ctl = Ctl::new(data_slots, leaders, manifest, assignments);
        let (ctx, latest) = (tasks.ctx().clone(), Rc::clone(ctl.assignments()));
        // The health checks say so at once: the slot stops only after the data slots
        tasks.spawn(async move {
            ctx.cancelled().await;
            latest.close();
        });
        CtlSlot {
            tasks,
            _guard: server_ctx.drop_guard(),
            ctl,
            binding: Mutex::new(()),
            data_slots,
        }
    }

    /// What the slot runs beside its messages, whose context ends with that of the server.
    pub(super) fn tasks(&self) -> &Tasks {
        &self.tasks
    }

    /// The latest assignments, which close as the context of the server ends.
    pub(super) fn assignments(&self) -> &Rc<SlotAssignments> {
        self.ctl.assignments()
    }

    /// Binds the server to `instance_id`, as [`ServerCtl::bind`], one handshake at a time.
    pub(super) async fn bind(&self, instance_id: &str) -> Result<Binding, SlotError> {
        let _binding = self.binding.lock().await;
        self.check_open()?;
        self.ctl.bind(instance_id).await
    }

    /// Gives the data slots the `assignments`, as [`ServerCtl::assign`].
    pub(super) fn assign(&self, assignments: ShardAssignments) -> Result<(), SlotError> {
        self.check_open()?;
        self.ctl.assign(assignments)
    }

    /// Whether the server takes changes: not once its context has ended, though the slot stops only
    /// after the data slots, whose calls it still answers.
    fn check_open(&self) -> Result<(), SlotError> {
        if self.tasks.ctx().is_cancelled() {
            return Err(SlotError::ServerClosing);
        }
        Ok(())
    }
}

impl<D: ShardDirector> fmt::Debug for CtlSlot<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CtlSlot")
            .field("data_slots", &self.data_slots)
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
                    self.ctl.find_or_assign_shard(shard, instance_id.as_deref())
                } else {
                    self.ctl.find_shard(shard)
                };
                let _ = reply.send(found);
            }
            // Every data slot has heard of it before the next message can
            // give the shard a slot again
            ToCtl::Left { shard } => {
                self.ctl.remove_shard(shard);
                for data_slot in (0..).map(SlotId::new).take(self.data_slots) {
                    mail(data_slot, ToData::Left { shard }).await;
                }
            }
            ToCtl::Lead { shards, reply } => {
                let led = lead_initial_shards(&self.ctl, self.data_slots, shards, mail);
                let _ = reply.send(led.await);
            }
        }
    }

    async fn on_shutdown(&self, _: &SlotContext<Self>) {
        self.ctl.close();
    }

    /// Ends the tasks of the slot, and waits for them.
    async fn stop(&self, _: &SlotContext<Self>) {
        self.tasks.close().await;
    }
}

impl<D: ShardDirector + 'static> ServerInstance for SlotContext<CtlSlot<D>> {
    async fn instance_id(&self) -> Option<&str> {
        self.local().ctl.instance_id()
    }

    fn is_closing(&self) -> bool {
        self.local().check_open().is_err()
    }
}

impl<D: ShardDirector + 'static> Bridged for CtlSlot<D> {
    type Peer = DataSlot<D>;
}

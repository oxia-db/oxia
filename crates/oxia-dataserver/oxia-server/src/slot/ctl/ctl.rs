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

use std::sync::Arc;

use grpc_compio::routing::SlotId;
use grpc_compio::server::{Bridged, Mailbox, SlotContext};
use oxia_async::{CancellationToken, DropGuard, Publisher, Tasks};
use oxia_ctl::manifest::Manifest;
use oxia_ctl::{Assignments, Ctl, ServerCtl};
use oxia_shard::{ShardDirector, ShardReader};

use super::ToCtl;
use super::config_file::follow_config_file;
use super::initial_shards::lead_initial_shards;
use crate::config::DataServerConfig;
use crate::slot::{DataSlot, ToData};

#[cfg(test)]
#[path = "../../test/slot/ctl/ctl.rs"]
mod tests;

/// The file system of the shards of `D`, the directors of the data slots, which the `MANIFEST` is
/// on too.
pub(super) type FsOf<D> = <<D as ShardDirector>::Shard as ShardReader>::Fs;

/// The slot that runs the [`Ctl`] of the server, and tells the data slots what they need to hear
/// of its changes. They expect it to be the slot 0 of its set. It follows the file of the
/// configuration too, whose changes are those of the whole server.
pub(crate) struct CtlSlot<D: ShardDirector> {
    /// What the slot runs beside its messages, in a child of the context of the server.
    tasks: Tasks,
    /// Cancels the context of the server as the slot ends, whatever ends it. Not the one of the
    /// tasks: a cancel doesn't reach the parent, and the end of a slot ends the whole server.
    _guard: DropGuard,
    ctl: Ctl<FsOf<D>>,
    data_slots: usize,
}

impl<D: ShardDirector> CtlSlot<D> {
    /// The ctl slot of a server of `data_slots` in the context `server_ctx`, with its `manifest`, if
    /// it has no initial shards. It gives them the `assignments`, and follows the file of `config` from
    /// now on, if it comes from one.
    pub(crate) fn new(
        server_ctx: CancellationToken,
        config: &DataServerConfig,
        data_slots: usize,
        manifest: Option<Manifest<FsOf<D>>>,
        assignments: Publisher<Arc<Assignments>>,
    ) -> Self {
        let tasks = Tasks::new(server_ctx.child_token());
        if let Some(file) = config.file() {
            let ctx = tasks.ctx().clone();
            tasks.spawn(follow_config_file(
                ctx,
                file.clone(),
                config.config().clone(),
            ));
        }
        CtlSlot {
            tasks,
            _guard: server_ctx.drop_guard(),
            ctl: Ctl::new(data_slots, manifest, assignments),
            data_slots,
        }
    }
}

impl<D: ShardDirector + 'static> Mailbox for CtlSlot<D> {
    type Message = ToCtl;

    /// The changes of the server wait here, for the disk or for the mailbox of
    /// a data slot, and so have one order. No data slot waits for this one as
    /// it handles a message.
    async fn on_message(&self, slot_ctx: &SlotContext<Self>, message: ToCtl) {
        let mail = async |data_slot: SlotId, message| {
            // Fails for a slot that has stopped, as the server closes
            let _ = slot_ctx.bridge().mailbox(data_slot).mail(message).await;
        };
        // Whoever asked may be gone, and no longer wait for the reply
        match message {
            ToCtl::Find {
                shard,
                may_open,
                instance_id,
                reply,
            } => {
                let found = if may_open {
                    self.ctl.place_shard(shard, instance_id.as_deref())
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
            ToCtl::Assign { assignments, reply } => {
                let _ = reply.send(self.ctl.assign(*assignments));
            }
            ToCtl::Lead { shards, reply } => {
                let led = lead_initial_shards(&self.ctl, self.data_slots, shards, mail);
                let _ = reply.send(led.await);
            }
            ToCtl::Bind { instance_id, reply } => {
                let _ = reply.send(self.ctl.bind(&instance_id).await);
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

impl<D: ShardDirector + 'static> Bridged for CtlSlot<D> {
    type Peer = DataSlot<D>;
}

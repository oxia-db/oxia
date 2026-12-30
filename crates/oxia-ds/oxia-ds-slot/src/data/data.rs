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

use std::fmt;
use std::rc::Rc;
use std::sync::{Arc, OnceLock};

use fanwal::Buffer;
use grpc_compio::server::{Bridged, Mailbox, SlotContext};
use oxia_async::{CancellationToken, Tasks};
use oxia_ds_db::{Factory, FactoryConfig};
use oxia_ds_shard::transport::ReplicationProvider;
use oxia_ds_shard::{
    DEFAULT_SEGMENT_SIZE, Director, DirectorConfig, LeaderCount, LogConfig, ShardDirector,
};
use oxia_metrics as metric;
use roble::Fs;

use super::{DataSlotConfig, SharedState};
use crate::admission::ServerInstance;
use crate::assignments::SlotAssignments;
use crate::ctl::CtlSlot;
use crate::initial::{LeadShards, handle_lead_shards};

#[cfg(test)]
#[path = "../test/data/data.rs"]
pub(super) mod tests;

/// A data slot: the shards that run there, and what their calls need.
pub struct DataSlot<D: ShardDirector> {
    /// What the slot runs beside its calls, in a child of the context of the server. Once that context
    /// ends, the server closes, and the slot refuses the calls for the shards.
    pub(super) tasks: Rc<Tasks>,
    /// The instance that the server is bound to, once it is. The slots share it, and so only the calls
    /// of the internal port read it, one atomic load each (D39), and the streams to the followers, as
    /// they open. No call clones the `Arc`: a clone writes a count that all the threads share.
    instance_id: Arc<OnceLock<String>>,
    /// The shards that the slot runs.
    pub(crate) director: Rc<D>,
    /// The latest assignments that the slot has heard of.
    pub(crate) assignments: Rc<SlotAssignments>,
}

impl<F: Fs + Clone + 'static, R: ReplicationProvider + 'static> DataSlot<Director<F, R>> {
    /// A data slot that starts from `config`, on its own thread, in the context
    /// `server_ctx` of the server, with what is `shared` with the others: it has
    /// no shard, and follows the assignments from now on, until its context
    /// ends. It counts those of its shards that lead in `leaders`.
    pub(crate) fn new(
        server_ctx: CancellationToken,
        config: &DataSlotConfig<F, R>,
        shared: &SharedState,
        leaders: LeaderCount,
    ) -> Self {
        let tasks = Rc::new(Tasks::new(server_ctx.child_token()));
        let instance_id = Arc::clone(&shared.instance_id);
        let instance = Box::new(move || instance_id.get().cloned().unwrap_or_default());
        let replication_provider = config.replication_provider_factory.make(instance);
        let storage = &config.storage;
        let cache_size_mb = usize::try_from(storage.database.read_cache_size_mb).unwrap_or(0);
        let databases = FactoryConfig {
            data_dir: storage.database.dir.clone(),
            cache_size_mb: (cache_size_mb / config.data_slots).max(1),
            notifications_retention: storage.notification.retention.to_duration(),
            meter_provider: Some(Arc::new(metric::meter_provider().clone())),
            ..FactoryConfig::default()
        };
        // With the minimum that fanwal reserves for it when the permits have room, and none otherwise
        let permits = &shared.log_buffer_permits;
        let log_buffer = Buffer::new(permits).unwrap_or_else(|error| {
            tracing::warn!(%error, "The wal cache is too small to reserve memory for each slot");
            let without_minimum = Buffer::builder(permits).min(0).build();
            without_minimum.expect("a buffer without a minimum takes nothing from its permits")
        });
        let director_config = DirectorConfig {
            databases: Rc::new(Factory::new(config.fs.clone(), databases)),
            log_config: LogConfig {
                base_dir: storage.wal.dir.clone(),
                segment_size: storage.wal.segment_size.unwrap_or(DEFAULT_SEGMENT_SIZE),
                retention: storage.wal.retention.to_duration(),
            },
            log_buffer,
            replication_provider,
            checksum_interval: config.checksum_interval,
            leaders,
        };
        let director = Rc::new(Director::new(director_config));
        let assignments = Rc::new(SlotAssignments::new());
        let ctx = tasks.ctx().clone();
        let (followed, latest) = (Rc::clone(&assignments), shared.assignments.clone());
        tasks.spawn(async move { followed.follow(ctx, latest).await });
        DataSlot {
            tasks,
            instance_id: Arc::clone(&shared.instance_id),
            director,
            assignments,
        }
    }
}

impl<D: ShardDirector + 'static> Mailbox for DataSlot<D> {
    /// Only for a server that has initial shards, as it starts. A data slot of a cluster gets no
    /// message at all: its shards come with the calls of the coordinator, and the data slots ask the
    /// ctl slot, not the other way round. It is temporary, as `initial` is: the message is `()` then, as
    /// grpc-compio asks for one.
    type Message = LeadShards;

    async fn on_message(&self, _: &SlotContext<Self>, message: LeadShards) {
        handle_lead_shards(self.tasks.ctx(), &*self.director, message).await;
    }

    /// Refuses the calls from now on, if the context of the server hasn't
    /// ended, ends the streams of the assignments and the watches of the
    /// health, and closes the shards, which ends their calls: the ports then
    /// give the few calls left a moment to end.
    async fn on_shutdown(&self, _: &SlotContext<Self>) {
        self.tasks.ctx().cancel();
        self.assignments.close();
        self.director.close().await;
    }

    /// Closes the shards that are left, as the initial ones of a server
    /// that failed to start, and waits for those that still close, then
    /// for the tasks of the slot. grpc-compio cuts it 5 s after a slot has
    /// failed: a shard that still closes then loses nothing that it
    /// acknowledged, as its log has that.
    async fn stop(&self, _: &SlotContext<Self>) {
        self.director.close().await;
        self.tasks.close().await;
    }
}

impl<D: ShardDirector + 'static> ServerInstance for SlotContext<DataSlot<D>> {
    fn instance_id(&self) -> Option<&str> {
        self.local().instance_id.get().map(String::as_str)
    }

    fn is_closing(&self) -> bool {
        self.local().tasks.is_closing()
    }
}

impl<D: ShardDirector + 'static> Bridged for DataSlot<D> {
    type Peer = CtlSlot<D>;
}

impl<D: ShardDirector + 'static> fmt::Debug for DataSlot<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataSlot")
            .field("closing", &self.tasks.is_closing())
            .finish_non_exhaustive()
    }
}

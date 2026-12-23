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
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use oxia_db::kvstore::{self, StoreEnv};
use oxia_dscp::assignment::ShardAssignmentsDispatcher;
use oxia_dsdp::ChecksumScheduler;
use oxia_dsdp::controller::shard_director::{ShardController, ShardDirector};
use oxia_metrics as metric;
use oxia_rt::Runtime;
use oxia_wal::{self as wal, TrimmerOptions};
use roble::Fs;

use crate::option::{Options, StorageOptions};
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::slots::{DpParts, InstanceId, Lead};

/// What a data slot calls, on its thread, for what makes its shards.
pub(crate) type Factory<S> =
    Box<dyn FnOnce(&Runtime, &InstanceId, &Assignments) -> DpParts<S> + Send>;

/// The slot's copy of the assignments.
pub(crate) type Assignments = Rc<ShardAssignmentsDispatcher>;

/// What the shards of a data slot, one of `slots`, are made of: their
/// databases and their logs on `fs`, by the `storage` options.
#[derive(Debug, Clone)]
pub(super) struct Storage<F> {
    pub(super) fs: F,
    pub(super) options: StorageOptions,
    pub(super) slots: usize,
    /// How often the leaders record the checksums of their databases: never,
    /// if zero.
    pub(super) checksum_interval: Duration,
}

impl<F: Fs + Clone + 'static> Storage<F> {
    /// The storage of a server with `options`, on `fs`.
    pub(super) fn new(fs: F, options: &Options) -> Self {
        Storage {
            fs,
            options: options.storage.clone(),
            slots: options.server.cores().get(),
            checksum_interval: options.scheduler.checksum.interval.to_duration(),
        }
    }

    /// The parts of the slot of `runtime`, whose leaders call their followers
    /// through `rpc`, and which leads its shards with `lead`, in a standalone
    /// server.
    pub(super) fn slot_parts<R: ReplicationRpc + 'static>(
        &self,
        runtime: &Runtime,
        rpc: Rc<R>,
        assignments: &Assignments,
        lead: Option<Lead<ShardController<F, R>>>,
    ) -> DpParts<ShardController<F, R>> {
        let director = self.new_director(runtime, &rpc, assignments);
        if !self.checksum_interval.is_zero() {
            let scheduler =
                ChecksumScheduler::new(runtime.clone(), self.checksum_interval, &director);
            runtime.spawn(scheduler.run()).detach();
        }
        DpParts {
            new_shard: Box::new(move |shard, entry| director.new_shard(shard, Box::new(entry))),
            close: Some(Box::new(move || Box::pin(async move { rpc.close().await }))),
            lead,
        }
    }

    fn new_director<R: ReplicationRpc + 'static>(
        &self,
        runtime: &Runtime,
        rpc: &Rc<R>,
        assignments: &Assignments,
    ) -> Rc<ShardDirector<F, R>> {
        let options = &self.options;
        let cache_size_mb = usize::try_from(options.database.read_cache_size_mb).unwrap_or(0);
        let kv_factory = kvstore::Factory::new(
            StoreEnv::new(self.fs.clone(), runtime.clone()),
            kvstore::FactoryOptions {
                data_dir: options.database.dir.clone(),
                cache_size_mb: (cache_size_mb / self.slots).max(1),
                // The log of the shard holds the writes
                use_wal: false,
                sync_data: false,
            },
        )
        .notifications_retention(options.notification.retention.to_duration())
        .meter_provider(Arc::new(metric::meter_provider().clone()));
        let wal_factory = wal::Factory::new(
            self.fs.clone(),
            runtime.clone(),
            wal::FactoryOptions {
                base_dir: options.wal.dir.clone(),
                log: wal::Options {
                    sync_data: options.wal.is_sync_enabled(),
                    ..wal::Options::default()
                },
                trimmer: TrimmerOptions {
                    retention: options.wal.retention.to_duration(),
                    ..TrimmerOptions::default()
                },
            },
        );
        ShardDirector::new(
            runtime.clone(),
            Rc::new(kv_factory),
            wal_factory,
            Rc::clone(rpc),
            Rc::<ShardAssignmentsDispatcher>::clone(assignments),
        )
    }
}

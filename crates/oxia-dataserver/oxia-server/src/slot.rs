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

//! The data slots of the server: what makes the state of each, from the options.

use std::rc::Rc;
use std::sync::Arc;

use fanwal::{Buffer, Permits};
use oxia_db::kvstore::{self, StoreEnv};
use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_dscp::slots::Data;
use oxia_dsdp::ChecksumScheduler;
use oxia_dsdp::rpc::ReplicationRpc;
use oxia_dsdp::shard::director::ShardDirector;
use oxia_dsdp::slots::{DataSlot, InstanceId};
use oxia_dsdp::wal::WalOptions;
use oxia_metrics::{self as metric};
use oxia_rt::Runtime;
use roble::Fs;

use crate::option::Options;

#[cfg(test)]
#[path = "test/slot.rs"]
mod tests;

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
}

impl<F: Fs + Clone + 'static, R: ReplicationRpc + 'static> SlotFactory<F, R> {
    pub(crate) fn new(options: Options, fs: F, new_rpc: NewRpc<R>) -> Self {
        let cache_size_mb = usize::try_from(options.storage.wal.cache_size_mb).unwrap_or(0);
        SlotFactory {
            permits: Permits::new(cache_size_mb.saturating_mul(1024 * 1024)),
            options,
            fs,
            new_rpc,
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
        let assignments = Rc::new(ShardAssignmentsDispatcher::new());
        let director = self.new_director(&runtime, rpc);
        let interval = self.options.scheduler.checksum.interval.to_duration();
        if !interval.is_zero() {
            let scheduler = ChecksumScheduler::new(interval, &director);
            runtime.spawn(scheduler.run()).detach();
        }
        DataSlot::new(runtime, director, assignments, instance_id)
    }

    /// The director of the shards of the data slot of `runtime`, whose leaders call their
    /// followers through `rpc`.
    fn new_director(&self, runtime: &Runtime, rpc: Rc<R>) -> Rc<ShardDirector<F, R>> {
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
        let wal_options = WalOptions {
            base_dir: storage.wal.dir.clone(),
            ..WalOptions::default()
        };
        ShardDirector::new(
            runtime.clone(),
            Rc::new(kv_factory),
            wal_options,
            slot_buffer(&self.permits),
            rpc,
        )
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

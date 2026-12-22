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

use std::cell::OnceCell;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use oxia_metrics as metric;
use oxia_rt::Runtime;
use roble::Fs;

use crate::option::StorageOptions;
use crate::router::shards::Entry;
use crate::rpc::rpc_provider::ReplicationRpc;
use oxia_db::kvstore::{self, StoreEnv};
use oxia_dscp::assignment::ShardAssignmentsDispatcher;
use oxia_dsdp::ChecksumScheduler;
use oxia_dsdp::controller::shards_director::{ShardDirector, ShardsDirector};
use oxia_wal::{self as wal, TrimmerOptions};

use super::error::StartError;

/// What makes the shards of a core.
pub(super) type NewShard<S> = Box<dyn Fn(i64, Entry<S>) -> S>;

/// Closes what the shards of a core share, once its ports have closed, as Go's
/// server closes its `ReplicationRpcProvider` last.
pub(super) type CloseShared = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()>>>>;

/// Leads a shard of a standalone server, which its core runs, before the core
/// serves its public port.
pub(super) type Lead<S> =
    Box<dyn Fn(Rc<S>) -> Pin<Box<dyn Future<Output = Result<(), StartError>>>>>;

/// What a core makes, on its thread, for its shards.
pub(super) struct CoreParts<S> {
    /// What makes its shards.
    pub(super) new_shard: NewShard<S>,
    /// What closes what they share.
    pub(super) close: Option<CloseShared>,
    /// What leads them, in a standalone server.
    pub(super) lead: Option<Lead<S>>,
}

/// What a core calls, on its thread, for what it makes for its shards.
pub(super) type Factory<S> =
    Box<dyn FnOnce(&Runtime, &InstanceId, &Assignments) -> CoreParts<S> + Send>;

/// The id of the instance that a core's server is bound to, once it is.
pub(super) type InstanceId = Rc<OnceCell<String>>;

/// The core's copy of the assignments.
pub(super) type Assignments = Rc<ShardAssignmentsDispatcher>;

/// The director of the shards of a core on `runtime`, one of `cores`, with
/// the `storage` options on `fs`, whose leaders call their followers through
/// `rpc`.
pub(super) fn new_director<F: Fs + Clone + 'static, R: ReplicationRpc + 'static>(
    runtime: &Runtime,
    fs: &F,
    storage: &StorageOptions,
    cores: usize,
    rpc: &Rc<R>,
    assignments: &Assignments,
) -> Rc<ShardsDirector<F, R>> {
    let cache_size_mb = usize::try_from(storage.database.read_cache_size_mb).unwrap_or(0);
    let kv_factory = kvstore::Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        kvstore::FactoryOptions {
            data_dir: storage.database.dir.clone(),
            cache_size_mb: (cache_size_mb / cores).max(1),
            // The log of the shard holds the writes
            use_wal: false,
            sync_data: false,
        },
    )
    .notifications_retention(storage.notification.retention.to_duration())
    .meter_provider(Arc::new(metric::meter_provider().clone()));
    let wal_factory = wal::Factory::new(
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: storage.wal.dir.clone(),
            log: wal::Options {
                sync_data: storage.wal.is_sync_enabled(),
                ..wal::Options::default()
            },
            trimmer: TrimmerOptions {
                retention: storage.wal.retention.to_duration(),
            },
            memory_limit: wal_memory_limit(storage.wal.cache_size_mb, cores),
        },
    );
    ShardsDirector::new(
        runtime.clone(),
        Rc::new(kv_factory),
        wal_factory,
        Rc::clone(rpc),
        Rc::<ShardAssignmentsDispatcher>::clone(assignments),
    )
}

fn wal_memory_limit(cache_size_mb: i64, cores: usize) -> usize {
    match usize::try_from(cache_size_mb) {
        Ok(mb) if mb > 0 => mb * 1024 * 1024 / cores.max(1),
        _ => wal::DEFAULT_MEMORY_LIMIT,
    }
}

pub(super) fn director_parts<F: Fs + Clone + 'static, R: ReplicationRpc + 'static>(
    runtime: &Runtime,
    fs: &F,
    storage: &StorageOptions,
    cores: usize,
    checksum_interval: Duration,
    rpc: Rc<R>,
    assignments: &Assignments,
) -> (NewShard<ShardDirector<F, R>>, Option<CloseShared>) {
    let director = new_director(runtime, fs, storage, cores, &rpc, assignments);
    if !checksum_interval.is_zero() {
        let scheduler = ChecksumScheduler::new(runtime.clone(), checksum_interval, &director);
        runtime.spawn(scheduler.run()).detach();
    }
    let close: CloseShared = Box::new(move || Box::pin(async move { rpc.close().await }));
    let new_shard: NewShard<ShardDirector<F, R>> =
        Box::new(move |shard, entry| director.new_shard(shard, Box::new(entry)));
    (new_shard, Some(close))
}

pub(super) trait NewShards<S>:
    FnOnce(&Runtime, &InstanceId, &Assignments) -> CoreParts<S>
{
}

impl<S, N: FnOnce(&Runtime, &InstanceId, &Assignments) -> CoreParts<S>> NewShards<S> for N {}

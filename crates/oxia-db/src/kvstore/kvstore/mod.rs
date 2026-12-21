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

//! The store of a shard on roble, as Go's `kv_pebble.go`: the factory that
//! opens the stores, the store's reads, its iterators, its write batches, and
//! the loader of a snapshot.

mod factory;
mod get_buf;
mod iterators;
mod kv;
mod snapshot_loader;
mod write_batch;

pub use self::factory::{
    BATCH_GET_NEW_ITER, DEFAULT_NOTIFICATIONS_RETENTION, Factory, FactoryOptions,
    MAX_SNAPSHOT_CHUNK_SIZE, StoreEnv, cleanup_snapshots,
};
pub use self::get_buf::GetBuf;
pub use self::iterators::{KeyIter, PrefixIter};
pub use self::kv::{IteratorOpts, Kv};
pub use self::snapshot_loader::SnapshotLoader;
pub use self::write_batch::WriteBatch;

// What the other submodules of `kvstore` use
pub(in crate::kvstore) use self::factory::remove_all;

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../../test/kvstore/kvstore/mod.rs"]
pub mod tests;

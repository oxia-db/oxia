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

//! The store of a shard's records, as `oxiad/dataserver/database/kvstore` is
//! in Go, on roble where Go has Pebble (`docs/rust/2-architecture.md` §5).
//!
//! It encodes the keys, so that the store sorts them in the order of the
//! shard's key sorting (`oxia_key::compare`), and keeps the internal keys
//! out of the reads that don't ask for them. The [`Factory`](crate::Factory) opens the stores of
//! the shards of a slot, which share one block cache.
//!
//! roble's defaults are the options that Go gives Pebble: 4 MiB memtables,
//! 16 KiB blocks with a bloom filter of 10 bits per key, L0 uncompressed and
//! Snappy below, and the format of `FormatVirtualSSTables`. L0 is compacted
//! from two sublevels, where Pebble's score of L0, twice its depth over
//! `L0CompactionThreshold` (4), reaches one.
//!
//! A [`Snapshot`] is a checkpoint of a store that a leader sends to a follower
//! chunk by chunk, and a [`SnapshotLoader`] installs it in place of the
//! follower's store, as Go's do.
//!
//! A store whose key encoding isn't the one asked for is converted to it when
//! it opens (`formats`).
//!
//! A store records Oxia's own metrics, `oxia_server_kv_*`, next to roble's
//! (D21), which a factory exports when it is given a meter provider.

mod formats;
mod iterators;
mod kv;
mod open;
mod snapshot;
mod snapshot_loader;
mod snapshot_reader;
mod write_batch;

pub(crate) use roble::Comparison;

pub(crate) use self::formats::sync_replacement;
pub(crate) use self::iterators::{KeyIter, PrefixIter};
pub(crate) use self::kv::{GetBuf, IteratorConfig, Kv};
pub(crate) use self::open::{StoreEnv, database_replaced, generation_key, remove_all};
pub use self::snapshot::{Snapshot, SnapshotChunk};
pub use self::snapshot_loader::SnapshotLoader;
pub(crate) use self::snapshot_loader::{has_install_mark, remove_install_mark};
pub(crate) use self::snapshot_reader::{SnapshotReader, open_snapshot_reader};
pub(crate) use self::write_batch::WriteBatch;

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
#[path = "../test/kvstore/mod.rs"]
pub mod tests;

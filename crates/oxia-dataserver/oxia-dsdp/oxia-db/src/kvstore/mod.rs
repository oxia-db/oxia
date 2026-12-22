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
//! out of the reads that don't ask for them. A [`Factory`] opens the stores of
//! the shards of a core, which share one block cache.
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
mod kvstore;
mod snapshot;
mod snapshot_reader;

pub use self::kvstore::{
    BATCH_GET_NEW_ITER, DEFAULT_NOTIFICATIONS_RETENTION, Factory, FactoryOptions, GetBuf,
    IteratorOpts, KeyIter, Kv, MAX_SNAPSHOT_CHUNK_SIZE, PrefixIter, SnapshotLoader, StoreEnv,
    WriteBatch, cleanup_snapshots,
};
pub use roble::Comparison;
pub use snapshot::{Snapshot, SnapshotChunk};
pub use snapshot_reader::{SnapshotReader, open_snapshot_reader};

// What the submodules use of the code of `kvstore`, which was in this file
use self::kvstore::remove_all;
use super::DbError;

// The tests of `kvstore`, whose helpers the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::kvstore::tests;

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

//! A shard's database, as `oxiad/dataserver/database` is in Go, on a roble
//! store where the Go server has Pebble (`docs/rust/2-architecture.md` §5).
//!
//! [`Db`] applies the requests of the log's entries, each in a batch of its
//! own: the batch that the Go database commits for it, byte for byte, which
//! the database's checksum chains to the ones before. Its tests hold roble to
//! the databases that the Go database writes, and to the batches it commits.
//!
//! A split child filters the snapshot of its parent, and the parent's entries,
//! to its hash range (`split_filter`), or holds all the records of its parent
//! until the split completes, with a deferred filter that its reads and its own
//! writes apply, and that it deletes the other records with, in steps
//! (`split_deferred_filter`). It delivers, of the notifications that it
//! inherits, those of its side of the split (`split_notifications`).
//!
//! Each database runs the trimmer of its notifications from its open to its
//! close (`notifications::trimmer`).
//!
//! Not ported yet: the logs other than those of the operations that a write
//! applies, of a reader of the notifications that waits, and of a pass of the
//! trimmer that fails.

mod cache;
mod checkpoint;
mod db;
pub(crate) mod formats;
pub mod index_key;
pub mod kvstore;
mod notifications;
mod sequences;
pub mod shadow_key;
mod snapshot;
mod snapshot_reader;
pub mod split_deferred_filter;
mod split_filter;
pub mod split_notifications;
mod term;
mod trimmer;
mod waiters;

pub use db::*;

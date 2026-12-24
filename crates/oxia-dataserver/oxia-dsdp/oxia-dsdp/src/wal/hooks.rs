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

//! What a shard does when things happen to its log.

use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::sync::Arc;

use fanwal::{Hooks, Recovery};

/// Makes durable what the database applied, before the log trims the entries:
/// the database keeps no log of its own (`use_wal: false`), and applies the
/// entries after its last flush again from the log after a crash.
pub(crate) trait FlushDatabase {
    /// Flushes the database.
    async fn flush_database(&self) -> io::Result<()>;
}

/// The hooks of the log of a shard: it flushes the database before a trim,
/// and keeps the cause of a failure, which stops the shard.
#[derive(Clone)]
pub(super) struct ShardHooks<D> {
    pub(super) namespace: String,
    pub(super) shard: i64,
    pub(super) flush: D,
    /// The cause of the failure of the log, which [`ShardWal`] reads.
    ///
    /// [`ShardWal`]: super::ShardWal
    pub(super) failure: Rc<RefCell<Option<Arc<io::Error>>>>,
}

impl<D: FlushDatabase> Hooks for ShardHooks<D> {
    async fn before_trim(&self, offset: u64) -> io::Result<()> {
        self.flush.flush_database().await.inspect_err(|error| {
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                offset,
                %error,
                "Failed to flush the database before trimming the wal"
            );
        })
    }

    async fn on_recover(&self, recovery: Recovery) {
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            head = recovery.head,
            dropped_bytes = recovery.dropped_bytes,
            created = recovery.created,
            "Opened the wal"
        );
    }

    async fn on_disk_full(&self) {
        tracing::warn!(
            namespace = self.namespace,
            shard = self.shard,
            "The disk has no room for the next segment of the wal"
        );
    }

    async fn on_failed(&self, error: Arc<io::Error>) {
        tracing::error!(
            namespace = self.namespace,
            shard = self.shard,
            %error,
            "The wal failed: the shard stops until it is opened again"
        );
        *self.failure.borrow_mut() = Some(error);
    }
}

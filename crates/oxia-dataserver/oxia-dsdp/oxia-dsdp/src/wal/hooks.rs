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

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;

use fanwal::{Hooks, Recovery};

/// Makes durable what the database applied, before the log trims the entries:
/// the database keeps no log of its own (`use_wal: false`), and a crash loses
/// what its memtables hold, which it applies again from the log.
pub(crate) type FlushDatabase = Rc<dyn Fn() -> Pin<Box<dyn Future<Output = io::Result<()>>>>>;

/// The hooks of the log of a shard: they flush the database before a trim,
/// and log what happens to the log.
#[derive(Clone)]
pub(crate) struct ShardHooks {
    namespace: String,
    shard: i64,
    flush: FlushDatabase,
}

impl ShardHooks {
    /// The hooks of the log of `shard` of `namespace`, which flush the
    /// database with `flush` before a trim.
    pub(crate) fn new(namespace: &str, shard: i64, flush: FlushDatabase) -> Self {
        ShardHooks {
            namespace: namespace.to_owned(),
            shard,
            flush,
        }
    }

    pub(crate) fn namespace(&self) -> &str {
        &self.namespace
    }

    pub(crate) fn shard(&self) -> i64 {
        self.shard
    }
}

impl Hooks for ShardHooks {
    /// A trim waits for the flush, and a failed flush skips it: fanwal tries
    /// again on the next seal or move of the applied offset.
    async fn before_trim(&self, offset: u64) -> io::Result<()> {
        (self.flush)().await.inspect_err(|error| {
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

    async fn on_write_error(&self, error: Arc<io::Error>) {
        tracing::warn!(
            namespace = self.namespace,
            shard = self.shard,
            %error,
            "A write of the wal failed: it fails the writes until the disk recovers"
        );
    }

    async fn on_failed(&self, error: Arc<io::Error>) {
        tracing::error!(
            namespace = self.namespace,
            shard = self.shard,
            %error,
            "The wal stopped for good: the shard fails its writes until the server restarts"
        );
    }
}

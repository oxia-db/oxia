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

use std::io;
use std::sync::Arc;

use fanwal::{Hooks, Recovery};

/// The hooks of the log of a shard: they run what comes before a trim, and log what happens to the
/// log.
pub(super) struct ShardHooks<T> {
    pub(super) namespace: String,
    pub(super) shard: i64,
    pub(super) before_trim: T,
}

impl<T: AsyncFn() -> io::Result<()>> Hooks for ShardHooks<T> {
    /// A trim waits for it, and a failure skips the trim: fanwal tries again on the next seal or move
    /// of the applied offset.
    async fn before_trim(&self, offset: u64) -> io::Result<()> {
        (self.before_trim)().await.inspect_err(|error| {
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

#[cfg(test)]
#[path = "../../test/storage/log/hooks.rs"]
mod tests;

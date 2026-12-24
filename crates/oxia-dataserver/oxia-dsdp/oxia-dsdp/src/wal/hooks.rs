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

use crate::error::WalError;

/// Makes durable what the database applied, before the log trims the entries:
/// the database keeps no log of its own (`use_wal: false`), and applies the
/// entries after its last flush again from the log after a crash.
pub(crate) trait FlushDatabase {
    /// Flushes the database.
    async fn flush_database(&self) -> io::Result<()>;
}

/// Why the log of a shard stopped, if it did, which its hooks record: every
/// call of the log fails from then on, and only a new log goes on. Its clones
/// share it.
#[derive(Clone, Debug, Default)]
pub(crate) struct WalFailure(Rc<RefCell<Option<Arc<io::Error>>>>);

impl WalFailure {
    /// The cause of the failure, if the log failed.
    pub(crate) fn cause(&self) -> Option<Arc<io::Error>> {
        self.0.borrow().clone()
    }

    /// Fails with the cause once the log failed.
    ///
    /// # Errors
    ///
    /// [`WalError::Log`] with [`fanwal::Error::Failed`].
    pub(crate) fn check(&self) -> Result<(), WalError> {
        match &*self.0.borrow() {
            Some(cause) => Err(WalError::Log(fanwal::Error::Failed(Arc::clone(cause)))),
            None => Ok(()),
        }
    }

    fn record(&self, cause: Arc<io::Error>) {
        *self.0.borrow_mut() = Some(cause);
    }
}

/// The hooks of the log of a shard: they flush the database before a trim,
/// and record a failure, which stops the shard.
#[derive(Clone)]
pub(crate) struct ShardHooks<D> {
    namespace: String,
    shard: i64,
    flush: D,
    failure: WalFailure,
}

impl<D> ShardHooks<D> {
    /// The hooks of the log of `shard` of `namespace`, which flush the
    /// database with `flush`, and record a failure in `failure`.
    pub(crate) fn new(namespace: &str, shard: i64, flush: D, failure: WalFailure) -> Self {
        ShardHooks {
            namespace: namespace.to_owned(),
            shard,
            flush,
            failure,
        }
    }

    pub(crate) fn namespace(&self) -> &str {
        &self.namespace
    }

    pub(crate) fn shard(&self) -> i64 {
        self.shard
    }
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
        self.failure.record(error);
    }
}

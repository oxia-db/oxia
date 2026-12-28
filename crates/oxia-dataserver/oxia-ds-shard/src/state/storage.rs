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
//! The log and the database of a shard, which one state after the other works on: its [`Storage`].

use std::io;
use std::time::{SystemTime, UNIX_EPOCH};

use oxia_ds_db::{Database, DatabaseReader, Db};
use oxia_ds_key::compare::Encoder;
use roble::Fs;

use crate::Shard;
use crate::error::ShardError;
use crate::log::{Log, WatchedOffset};
use crate::replication::ReplicationProvider;
use crate::shard::ShardInner;
use crate::state::CommitOffset;

/// The log and the database of a shard, open, with what is committed. A state takes them apart, and gives them
/// back as it closes: nothing works on them then, and the next state goes on with them.
///
/// The two belong together, whenever the process dies: a snapshot that takes the place of the database makes
/// the log void as it does, and the next open removes that one first.
pub(crate) struct Storage<F: Fs> {
    pub(crate) log: Log,
    pub(crate) db: Db<F>,
    pub(crate) commit: CommitOffset,
}

impl<F: Fs + 'static> Storage<F> {
    /// Opens the database of `shard`, in its namespace, with the key sorting `key_sorting`, or with its own
    /// without one, then its log. They stay open from one state to the next: only a snapshot, or another key
    /// sorting, replaces them, and only a failure has them open again.
    ///
    /// The database opens first, and closes last: the log opens after the last entry that the database
    /// applied, so that its recovery discards only entries past that one, and has the database flushed
    /// before it trims.
    pub(crate) async fn open<R: ReplicationProvider + 'static>(
        shard: &Shard<F, R>,
        key_sorting: Option<Encoder>,
    ) -> Result<Self, ShardError> {
        let ShardInner {
            id,
            namespace,
            config,
            ..
        } = &*shard.inner;
        let (databases, log_config) = (&config.databases, &config.log_config);
        let remove_log = async || {
            tracing::info!(
                namespace,
                shard = id,
                "Removing the wal of the replaced database"
            );
            let removed = Log::remove(log_config, namespace, *id).await;
            removed.map_err(|error| error.change_failed("failed to delete WAL"))
        };
        let finished = databases.finish_install(namespace, *id, remove_log);
        finished.await?;
        let db = databases.open(namespace, *id, key_sorting).await?;
        let applied = WatchedOffset::at(db.reader().applied_offset());
        let commit = CommitOffset::at(applied.get());
        // Weak: the database closes once its last reader is dropped, and whoever still has the log keeps
        // this with it
        let weak = db.reader().downgrade();
        // The database keeps no log of its own: a crash loses what its memtables hold, which it applies
        // again from this one. Once it has closed, it has nothing left to flush
        let flush = async move || match weak.upgrade() {
            Some(db) => db.flush().await.map_err(io::Error::other),
            None => Ok(()),
        };
        let log = Log::open(
            log_config,
            &config.log_buffer,
            namespace,
            *id,
            &applied,
            commit.committed(),
            flush,
        );
        match log.await {
            Ok(log) => {
                #[cfg(any(test, feature = "test-util"))]
                (shard.inner.files).replace(Some((db.reader().downgrade(), log.clone())));
                Ok(Storage { log, db, commit })
            }
            Err(error) => {
                let _ = db.close().await;
                Err(error)
            }
        }
    }

    /// Closes the log, and the database, once every reader of it is dropped, such as those of the reads in
    /// progress. Both close even if one fails to.
    pub(crate) async fn close(self) -> Result<(), ShardError> {
        let log = self.log.close().await;
        self.db.close().await?;
        log
    }

    /// Deletes the log, then the database, once the readers of it have ended, even if the log doesn't go.
    pub(crate) async fn delete(self) -> Result<(), ShardError> {
        let log = self.log.delete().await;
        self.db.delete().await?;
        log
    }
}

/// The time that is written into the entries and the records, in milliseconds.
pub(crate) fn now_millis() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_millis() as u64)
}

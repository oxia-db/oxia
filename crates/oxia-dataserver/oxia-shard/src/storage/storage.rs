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

//! How the log and the database of a shard open and close together, for the roles and for the event
//! loop.

use std::io;
use std::rc::Rc;
use std::time::{SystemTime, UNIX_EPOCH};

use oxia_db::{Database, DatabaseReader, Db};
use oxia_key::compare::Encoder;
use roble::Fs;

use crate::context::ShardContext;
use crate::error::ShardError;
use crate::state::CommitOffset;
use crate::storage::log::{Log, WatchedOffset};

/// What a state of a shard has, and passes on to the next: its log, its database, and what is
/// committed.
pub(crate) type OpenFiles<F> = (Log, Db<F>, CommitOffset);

/// Opens the database of the shard, in `namespace`, with the key sorting `key_sorting`, or with
/// its own without one, then its log, whose recovery discards only the entries
/// past those that the database applied. The log of a database that a snapshot
/// replaced goes first.
pub(crate) async fn open<F: Fs + 'static, R: 'static>(
    shard_ctx: Rc<ShardContext<F, R>>,
    namespace: &str,
    key_sorting: Option<Encoder>,
) -> Result<OpenFiles<F>, ShardError> {
    let (databases, log_config) = (&shard_ctx.config.databases, &shard_ctx.config.log_config);
    let shard = shard_ctx.id;
    let remove_log = async || {
        tracing::info!(
            namespace,
            shard,
            "Removing the wal of the replaced database"
        );
        let removed = Log::remove(log_config, namespace, shard).await;
        removed.map_err(|error| error.change_failed("failed to delete WAL"))
    };
    let finished = databases.finish_install(namespace, shard, remove_log);
    finished.await?;
    let db = databases.open(namespace, shard, key_sorting).await?;
    let applied = WatchedOffset::at(db.reader().applied_offset());
    let commit = CommitOffset::at(applied.get());
    // Weak: the database closes once its last reader is dropped, and whoever still reads the log keeps
    // this with it
    let weak = db.reader().downgrade();
    // The database keeps no log of its own: a crash loses what its memtables hold, which it applies
    // again from this one. Once it has closed, it has nothing left to flush
    let flush = async move || match weak.upgrade() {
        Some(db) => db.flush().await.map_err(io::Error::other),
        None => Ok(()),
    };
    let log_buffer = &shard_ctx.config.log_buffer;
    let log = Log::open(
        log_config,
        log_buffer,
        namespace,
        shard,
        &applied,
        commit.committed(),
        flush,
    );
    match log.await {
        Ok(log) => {
            #[cfg(any(test, feature = "test-util"))]
            (shard_ctx.files).replace(Some((db.reader().downgrade(), log.reader().clone())));
            Ok((log, db, commit))
        }
        Err(error) => {
            let _ = db.close().await;
            Err(error)
        }
    }
}

/// Opens the two as they are on disk, after a failure closed them: the shard goes on with
/// them, and still knows the commit offset that its leaders told it, `heard`. None if they
/// don't open: the next call that opens the shard tries again.
pub(crate) async fn recover<F: Fs + 'static, R: 'static>(
    shard_ctx: Rc<ShardContext<F, R>>,
    heard: i64,
) -> Option<OpenFiles<F>> {
    let (namespace, shard) = (shard_ctx.namespace(), shard_ctx.id);
    tracing::warn!(namespace, shard, "Recovering database after a failure");
    let opened = open(Rc::clone(&shard_ctx), namespace, None).await;
    let opened = opened.inspect_err(|error| {
        tracing::error!(
            namespace,
            shard,
            %error,
            "Failed to recover database, the shard is closed until its next call"
        );
    });
    let (log, db, mut commit) = opened.ok()?;
    commit.hear(heard);
    Some((log, db, commit))
}

/// The time that is written into the entries and the records, in milliseconds.
pub(crate) fn now_millis() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_millis() as u64)
}

/// Closes the log, then the database, once every reader of it is dropped, such as those of the
/// reads in progress. Both close even when one fails to.
pub(crate) async fn close<F: Fs + 'static>(log: Log, db: Db<F>) -> Result<(), ShardError> {
    let log = log.close().await;
    db.close().await?;
    log
}

#[cfg(test)]
#[path = "../test/storage/storage.rs"]
pub(crate) mod tests;

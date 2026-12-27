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

//! What a shard has on the disk of this member: its log, and the database of its replica, which the
//! log is applied to. How the two open and close together, for the roles and for the event loop.
//!
//! They go from one role of the shard to the next. A role that writes to the log takes the two apart:
//! the log goes to its quorum, or to its upstream, which gives it back as the role ends. Both stay
//! open meanwhile: only a snapshot, or another sorting of the keys, replaces them.
//!
//! The database opens first, and closes last. The log opens after the last entry that the database
//! applied, and has it flushed before it trims.
//!
//! The two belong together, whenever the process dies: a snapshot that takes the place of the
//! database makes the log void as it does, and the next open removes it.

use std::rc::Rc;

use oxia_db::{Database, DatabaseReader};
use oxia_key::compare::Encoder;
use roble::Fs;

use crate::env::ShardEnv;
use crate::error::ShardError;
use crate::log::{Log, ShardHooks, WatchedOffset};
use crate::replica::Replica;

/// Opens the database of the shard, with the key sorting `key_sorting`, or with
/// its own without one, then its log, whose recovery discards only the entries
/// past those that the database applied. The log of a database that a snapshot
/// replaced goes first.
pub(crate) async fn open<F: Fs + 'static, R: 'static>(
    env: Rc<ShardEnv<F, R>>,
    key_sorting: Option<Encoder>,
) -> Result<(Log, Replica<F, R>), ShardError> {
    let (databases, log_config) = (&env.config.databases, &env.config.log_config);
    let (namespace, shard) = (&*env.namespace, env.shard);
    let remove_log = async || {
        tracing::info!(
            namespace,
            shard,
            "Removing the wal of the replaced database"
        );
        let removed = Log::remove(log_config, namespace, shard).await;
        removed.map_err(|error| error.unavailable("failed to delete WAL"))
    };
    let finished = databases.finish_install(namespace, shard, remove_log);
    finished.await?;
    let db = databases.open(namespace, shard, key_sorting).await?;
    let applied = WatchedOffset::at(db.reader().applied_offset());
    let log = Log::open(
        log_config,
        &env.config.log_buffer,
        ShardHooks::new(namespace, shard, db.reader().downgrade()),
        &applied,
    );
    match log.await {
        Ok(log) => {
            let replica = Replica::new(env, log.reader().clone(), db, applied);
            Ok((log, replica))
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
    env: Rc<ShardEnv<F, R>>,
    heard: i64,
) -> Option<(Log, Replica<F, R>)> {
    let (namespace, shard) = (env.namespace.clone(), env.shard);
    tracing::warn!(namespace, shard, "Recovering database after a failure");
    let opened = open(env, None).await;
    let opened = opened.inspect_err(|error| {
        tracing::error!(
            namespace,
            shard,
            %error,
            "Failed to recover database, the shard is closed until its next call"
        );
    });
    let (mut log, replica) = opened.ok()?;
    log.hear(heard);
    Some((log, replica))
}

/// Closes the log, then the database, once every reader of it is dropped, such as those of the
/// reads in progress. Both close even when one fails to.
pub(crate) async fn close<F: Fs + 'static, R: 'static>(
    log: Log,
    replica: Replica<F, R>,
) -> Result<(), ShardError> {
    let db = replica.into_db().await;
    let log = log.close().await;
    db.close().await?;
    log
}

#[cfg(test)]
#[path = "test/storage.rs"]
pub(crate) mod tests;

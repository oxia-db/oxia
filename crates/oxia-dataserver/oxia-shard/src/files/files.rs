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

//! The log and the replica of a shard.

use std::rc::Rc;

use oxia_db::{Database, DatabaseReader};
use oxia_key::compare::Encoder;
use roble::Fs;

use crate::error::ShardError;
use crate::log::{Log, ShardHooks, WatchedOffset};
use crate::replica::Replica;
use crate::shard::ShardEnv;

/// What a shard has on this member: its log, and its replica, whose database the log is applied to.
///
/// It goes from one role of the shard to the next, and both stay open meanwhile.
///
/// The database opens first, and closes last. The log opens after the last entry that the database
/// applied, and has it flushed before it trims.
pub(crate) struct Files<F: Fs, R> {
    pub(crate) log: Log,
    pub(crate) replica: Replica<F, R>,
}

impl<F: Fs + 'static, R: 'static> Files<F, R> {
    /// Opens the database of the shard, with the key sorting `key_sorting`, or with
    /// its own without one, then its log, whose recovery discards only the entries
    /// past those that the database applied.
    pub(crate) async fn open(
        env: Rc<ShardEnv<F, R>>,
        key_sorting: Option<Encoder>,
    ) -> Result<Self, ShardError> {
        let (databases, log_config) = (&env.config.databases, &env.config.log_config);
        let (namespace, shard) = (&*env.namespace, env.shard);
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
                Ok(Files { log, replica })
            }
            Err(error) => {
                let _ = db.close().await;
                Err(error)
            }
        }
    }

    /// Closes the log, then the database, once every reader of it is dropped, such as those of the
    /// reads in progress. Both close even when one fails to.
    pub(crate) async fn close(self) -> Result<(), ShardError> {
        let db = self.replica.into_db().await;
        let log = self.log.close().await;
        db.close().await?;
        log
    }
}

#[cfg(test)]
#[path = "../test/files/files.rs"]
pub(crate) mod tests;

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

use std::cell::OnceCell;
use std::io;
use std::rc::{Rc, Weak};

use roble::Fs;

use super::follower_controller::FollowerController;
use crate::controller::term::TermConfig;
use crate::error::FollowerError;
use crate::wal::FlushDatabase;
use oxia_db::{Db, DbError, TermOptions, kvstore};

pub(super) async fn init_database<F: Fs>(
    kv_factory: &kvstore::Factory<F>,
    namespace: &str,
    shard: i64,
    config: Option<&TermConfig>,
) -> Result<(i64, i64, Db<F>), FollowerError> {
    let key_sorting = config.and_then(|config| config.key_sorting);
    let db = Db::open(kv_factory, namespace, shard, key_sorting).await?;
    let read = async {
        let (term, db_term_options) = db.read_term().await?;
        let options = match config {
            Some(config) => TermOptions::of_new_term(Some(config)),
            None => db_term_options,
        };
        db.enable_notifications(options.notifications_enabled);
        let commit_offset = db.read_commit_offset().await?;
        Ok::<_, DbError>((term, commit_offset))
    }
    .await;
    match read {
        Ok((term, commit_offset)) => Ok((term, commit_offset, db)),
        Err(error) => {
            let _ = db.close().await;
            Err(error.into())
        }
    }
}

/// Closes the database of the follower, if it has one that nothing else holds.
pub(super) async fn close_db<F: Fs>(db: Option<Rc<Db<F>>>) -> Result<(), DbError> {
    match db.and_then(Rc::into_inner) {
        Some(db) => db.close().await,
        None => Ok(()),
    }
}

/// Flushes the follower's database before the log trims the entries it
/// applied, unless a change of term, of log or of database holds the lock:
/// the trim waits for the next one then.
pub(in crate::controller::follow) struct FollowerFlush<F: Fs> {
    pub(super) controller: Rc<OnceCell<Weak<FollowerController<F>>>>,
}

impl<F: Fs> Clone for FollowerFlush<F> {
    fn clone(&self) -> Self {
        FollowerFlush {
            controller: Rc::clone(&self.controller),
        }
    }
}

impl<F: Fs + 'static> FlushDatabase for FollowerFlush<F> {
    async fn flush_database(&self) -> io::Result<()> {
        let Some(fc) = self.controller.get().and_then(Weak::upgrade) else {
            return Ok(());
        };
        let Ok(_lock) = fc.rw_mutex.try_read() else {
            return Err(io::Error::other(FollowerError::Busy.to_string()));
        };
        let db = fc.db().map_err(|e| io::Error::other(e.to_string()))?;
        db.flush()
            .await
            .map_err(|e| io::Error::other(e.to_string()))
    }
}

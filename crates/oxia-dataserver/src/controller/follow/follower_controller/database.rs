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

use std::cell::{Cell, OnceCell};
use std::rc::{Rc, Weak};

use buffa::EnumValue;
use oxia_common::compare::Encoder;
use oxia_proto::replication::{KeySortingType, NewTermOptionsView};
use roble::Fs;

use super::error::FollowerError;
use super::follower_controller::FollowerController;
use crate::db::{Db, DbError, TermOptions, kvstore};
use crate::wal::CommitOffsetProvider;

pub(super) async fn init_database<F: Fs>(
    kv_factory: &kvstore::Factory<F>,
    namespace: &str,
    shard: i64,
    new_term_options: Option<&NewTermOptionsView<'_>>,
) -> Result<(i64, i64, Db<F>), FollowerError> {
    let key_sorting = new_term_options.and_then(|options| encoder_of(options.key_sorting));
    let db = Db::open(kv_factory, namespace, shard, key_sorting).await?;
    let read = async {
        let (term, db_term_options) = db.read_term().await?;
        let options = match new_term_options {
            Some(options) => TermOptions::of_new_term(Some(options)),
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

pub(super) fn encoder_of(key_sorting: EnumValue<KeySortingType>) -> Option<Encoder> {
    match key_sorting.as_known() {
        Some(KeySortingType::NATURAL) => Some(Encoder::Natural),
        Some(KeySortingType::HIERARCHICAL) => Some(Encoder::Hierarchical),
        _ => None,
    }
}

pub(super) struct DbProvider<F: Fs> {
    pub(super) commit_offset: Rc<Cell<i64>>,
    pub(super) controller: Rc<OnceCell<Weak<FollowerController<F>>>>,
}

impl<F: Fs + 'static> CommitOffsetProvider for DbProvider<F> {
    fn commit_offset(&self) -> i64 {
        self.commit_offset.get()
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        let Some(fc) = self.controller.get().and_then(Weak::upgrade) else {
            return Ok(());
        };
        let Ok(_lock) = fc.rw_mutex.try_read() else {
            return Err(Box::new(FollowerError::Busy));
        };
        let db = fc.db()?;
        Ok(db.flush().await?)
    }
}

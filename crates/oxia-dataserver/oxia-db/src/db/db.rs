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

//! The database, its open and its close.

use oxia_key::compare::Encoder;
use roble::{FileFs, Fs};

use super::inner::Inner;
use super::{Change, DbReader, Written};
use crate::kvstore::Kv;
use crate::notifications::trim_periodically;
use crate::{Database, DbError, Factory};

/// The [`Database`] of a shard, on roble. A [`Factory`] opens it.
#[derive(Clone, Debug)]
pub struct Db<F: Fs = FileFs> {
    pub(crate) reader: DbReader<F>,
}

impl<F: Fs> Db<F> {
    /// Opens the database of `shard` of `namespace`, and starts to trim its notifications.
    pub(crate) async fn open(
        factory: &Factory<F>,
        namespace: &str,
        shard: i64,
        key_sorting: Option<Encoder>,
    ) -> Result<Self, DbError> {
        let inner = Inner::open(factory, namespace, shard, key_sorting).await?;
        let reader = DbReader::new(inner);
        let tasks = &reader.inner.tasks;
        let retention = factory.config.notifications_retention;
        tasks.spawn(trim_periodically(
            reader.downgrade(),
            tasks.ctx().clone(),
            retention,
        ));
        Ok(Db { reader })
    }

    /// Its store, once its tasks ended, and every other handle is dropped.
    async fn into_kv(self) -> Kv<F> {
        self.reader.inner.tasks.close().await;
        self.reader.into_inner().await.into_kv()
    }
}

impl<F: Fs> Database for Db<F> {
    type Fs = F;
    type Reader = DbReader<F>;

    fn reader(&self) -> &DbReader<F> {
        &self.reader
    }

    async fn write(&self, change: Change<'_>) -> Result<Written, DbError> {
        self.reader.inner.write(change).await
    }

    async fn close(self) -> Result<(), DbError> {
        self.into_kv().await.close().await
    }

    async fn delete(self) -> Result<(), DbError> {
        self.into_kv().await.delete().await
    }
}

#[cfg(test)]
#[path = "../test/db/db.rs"]
mod tests;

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

//! The handles on a database, and its close.

use std::fmt;
use std::rc::{Rc, Weak};

use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{ListRequestView, RangeScanRequestView, ReadRequestView};
use roble::{FileFs, Fs};
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

use super::inner::Inner;
use super::{Change, Gets, Keys, Records, Stats, Term, Written};
use crate::feature::Features;
use crate::kvstore::Kv;
use crate::notifications::trim_periodically;
use crate::{
    Database, DbError, Factory, NotificationsReader, SequenceUpdates, Snapshot, StoredSessions,
};

/// A handle on the [`Database`] of a shard, on roble. A [`Factory`] opens it.
pub struct Db<F: Fs = FileFs> {
    pub(crate) inner: Rc<Inner<F>>,
    // Dropped after `inner`: the close waits for it, and is then the last one
    handle: TaskTrackerToken,
}

/// A handle that doesn't keep the database open, as [`Weak`]: it closes without waiting for it.
#[derive(Clone, Debug)]
pub struct WeakDb<F: Fs = FileFs> {
    inner: Weak<Inner<F>>,
    handles: TaskTracker,
}

impl<F: Fs> WeakDb<F> {
    /// A handle on the database, or none once it is closed. The database closes once it is
    /// dropped.
    #[must_use]
    pub fn upgrade(&self) -> Option<Db<F>> {
        let inner = self.inner.upgrade()?;
        Some(Db {
            inner,
            handle: self.handles.token(),
        })
    }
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
        let db = Db {
            inner: Rc::new(inner),
            handle: TaskTracker::new().token(),
        };
        let tasks = &db.inner.tasks;
        let retention = factory.config.notifications_retention;
        tasks.spawn(trim_periodically(
            db.downgrade(),
            tasks.ctx().clone(),
            retention,
        ));
        Ok(db)
    }

    /// A handle that doesn't keep the database open.
    #[must_use]
    pub fn downgrade(&self) -> WeakDb<F> {
        WeakDb {
            inner: Rc::downgrade(&self.inner),
            handles: self.handle.task_tracker().clone(),
        }
    }

    /// Its store, once its tasks ended, and every other handle is dropped.
    async fn into_kv(self) -> Kv<F> {
        self.inner.tasks.close().await;
        let Db { mut inner, handle } = self;
        let handles = handle.task_tracker().clone();
        drop(handle);
        // The tracker waits for more handles until it's closed
        handles.close();
        loop {
            handles.wait().await;
            inner = match Rc::try_unwrap(inner) {
                Ok(inner) => return inner.into_kv(),
                Err(inner) => inner,
            };
            // A weak handle was upgraded as the last of the others was dropped
            assert!(!handles.is_empty(), "one handle closes the database");
        }
    }
}

impl<F: Fs> Clone for Db<F> {
    fn clone(&self) -> Self {
        Db {
            inner: Rc::clone(&self.inner),
            handle: self.handle.clone(),
        }
    }
}

impl<F: Fs> fmt::Debug for Db<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db")
            .field("handles", &self.handle.task_tracker().len())
            .finish_non_exhaustive()
    }
}

impl<F: Fs> Database for Db<F> {
    type Fs = F;

    async fn write(&self, change: Change<'_>) -> Result<Written, DbError> {
        self.inner.write(change).await
    }

    fn applied_offset(&self) -> i64 {
        self.inner.applied_offset.get()
    }

    async fn term(&self) -> Result<Term, DbError> {
        self.inner.term().await
    }

    fn features(&self) -> Features {
        self.inner.features.get()
    }

    fn key_sorting(&self) -> Encoder {
        self.inner.kv.encoder()
    }

    fn is_split_pending(&self) -> bool {
        self.inner.deferred_split_filter.borrow().is_some()
    }

    async fn stats(&self) -> Stats {
        self.inner.stats().await
    }

    fn read<'a>(&'a self, request: &'a ReadRequestView<'a>) -> Gets<'a, F> {
        self.inner.read(request)
    }

    async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<'_, F>, DbError> {
        self.inner.list(request).await
    }

    async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Records<'_, F>, DbError> {
        self.inner.range_scan(request).await
    }

    async fn sequence_updates(&self, sequence: &[u8]) -> Result<SequenceUpdates, DbError> {
        self.inner.sequence_updates(sequence).await
    }

    fn notifications(&self, after: i64) -> NotificationsReader<F> {
        let cursor = self
            .inner
            .notifications_tracker
            .cursor(after.wrapping_add(1));
        NotificationsReader::new(self.downgrade(), cursor)
    }

    fn trimmed_notifications_offset(&self) -> i64 {
        self.inner.notifications_tracker.trimmed_offset()
    }

    async fn sessions(&self) -> Result<StoredSessions, DbError> {
        self.inner.sessions().await
    }

    async fn snapshot(&self) -> Result<Snapshot<F>, DbError> {
        self.inner.kv.snapshot().await
    }

    async fn flush(&self) -> Result<(), DbError> {
        self.inner.kv.flush().await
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

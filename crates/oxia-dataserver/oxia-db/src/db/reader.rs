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

//! The readers of a database, and how its close waits for them, or ends them.

use std::cell::RefCell;
use std::fmt;
use std::rc::{Rc, Weak};

use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{ListRequestView, RangeScanRequestView, ReadRequestView};
use roble::{FileFs, Fs};
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

use super::inner::Inner;
use super::{Gets, Keys, Records, Stats, Term};
use crate::feature::Features;
use crate::{
    DatabaseReader, DbError, NotificationsReader, ReadInProgress, SequenceUpdates, Snapshot,
    StoredSessions,
};

/// The [`DatabaseReader`] of a [`Db`](super::Db).
pub struct DbReader<F: Fs = FileFs> {
    pub(crate) inner: Rc<Inner<F>>,
    // Dropped after `inner`: the close waits for it, and is then the last one
    handle: TaskTrackerToken,
}

/// A reader that doesn't keep the database open, as [`Weak`]: it closes without waiting for it.
#[derive(Clone, Debug)]
pub struct WeakDbReader<F: Fs = FileFs> {
    inner: Weak<Inner<F>>,
    handles: TaskTracker,
}

impl<F: Fs> WeakDbReader<F> {
    /// A reader of the database, or none once it is closed. The database closes once it is
    /// dropped.
    #[must_use]
    pub fn upgrade(&self) -> Option<DbReader<F>> {
        let inner = self.inner.upgrade()?;
        Some(DbReader {
            inner,
            handle: self.handles.token(),
        })
    }
}

impl<F: Fs> DbReader<F> {
    /// The first reader of the database of `inner`.
    pub(super) fn new(inner: Inner<F>) -> Self {
        DbReader {
            inner: Rc::new(inner),
            handle: TaskTracker::new().token(),
        }
    }

    /// A reader that doesn't keep the database open.
    #[must_use]
    pub fn downgrade(&self) -> WeakDbReader<F> {
        WeakDbReader {
            inner: Rc::downgrade(&self.inner),
            handles: self.handle.task_tracker().clone(),
        }
    }

    /// Has the database [end](ReadInProgress::end) `read` as it closes, unless what this returns is
    /// dropped by then: the read has the [grace](crate::FactoryConfig::close_grace) of a close to
    /// end by itself. The database waits for any other reader, however long that takes.
    pub fn end_on_close(&self, read: Rc<dyn ReadInProgress>) -> EndOnClose {
        self.inner.in_progress.add(read)
    }

    /// What the readers share, once every other one is dropped. It [ends](Self::end_on_close) those
    /// of the reads that last too long.
    pub(super) async fn into_inner(self) -> Inner<F> {
        let DbReader { mut inner, handle } = self;
        let handles = handle.task_tracker().clone();
        drop(handle);
        // The tracker waits for more handles until it's closed
        handles.close();
        let ended = oxia_rt::timeout(inner.close_grace, handles.wait());
        if ended.await.is_err() {
            inner.in_progress.end();
        }
        loop {
            handles.wait().await;
            inner = match Rc::try_unwrap(inner) {
                Ok(inner) => return inner,
                // A weak reader was upgraded as the last of the others was dropped
                Err(inner) => inner,
            };
        }
    }
}

impl<F: Fs> Clone for DbReader<F> {
    fn clone(&self) -> Self {
        DbReader {
            inner: Rc::clone(&self.inner),
            handle: self.handle.clone(),
        }
    }
}

impl<F: Fs> fmt::Debug for DbReader<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DbReader")
            .field("handles", &self.handle.task_tracker().len())
            .finish_non_exhaustive()
    }
}

impl<F: Fs> DatabaseReader for DbReader<F> {
    type Fs = F;

    fn applied_offset(&self) -> i64 {
        self.inner.applied_offset.get()
    }

    fn term(&self) -> Term {
        self.inner.term.borrow().clone()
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

    fn read<'request>(&self, request: &'request ReadRequestView<'request>) -> Gets<'request, F> {
        Gets::new(self.clone(), request)
    }

    async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<F>, DbError> {
        Keys::new(self, request).await
    }

    async fn range_scan(&self, request: &RangeScanRequestView<'_>) -> Result<Records<F>, DbError> {
        Records::new(self, request).await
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
        self.read_sessions().await
    }

    async fn snapshot(&self) -> Result<Snapshot<F>, DbError> {
        self.inner.kv.snapshot().await
    }

    async fn flush(&self) -> Result<(), DbError> {
        self.inner.kv.flush().await
    }
}

/// The reads in progress that a database ends as it closes.
#[derive(Default)]
pub(crate) struct InProgress(RefCell<Places>);

/// A place for each of them. The next one takes a place that is free, so that a read allocates
/// nothing (D39).
#[derive(Default)]
struct Places {
    reads: Vec<Option<Rc<dyn ReadInProgress>>>,
    free: Vec<usize>,
}

impl InProgress {
    /// Ends `read` with the others, until what this returns is dropped.
    fn add(self: &Rc<Self>, read: Rc<dyn ReadInProgress>) -> EndOnClose {
        let mut places = self.0.borrow_mut();
        let place = places.free.pop().unwrap_or(places.reads.len());
        if place == places.reads.len() {
            places.reads.push(None);
        }
        places.reads[place] = Some(read);
        EndOnClose {
            in_progress: Rc::clone(self),
            place,
        }
    }

    /// Ends the reads.
    fn end(&self) {
        // Out of the borrow, as each of them leaves its place as it ends
        let reads: Vec<_> = {
            let mut places = self.0.borrow_mut();
            places.reads.iter_mut().filter_map(Option::take).collect()
        };
        for read in reads {
            read.end();
        }
    }
}

impl fmt::Debug for InProgress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let places = self.0.borrow();
        f.debug_struct("InProgress")
            .field("reads", &(places.reads.len() - places.free.len()))
            .finish()
    }
}

/// Has a database [end](DbReader::end_on_close) a read as it closes, until this is dropped.
#[derive(Debug)]
#[must_use = "the database only ends the read as long as it lives"]
pub struct EndOnClose {
    in_progress: Rc<InProgress>,
    place: usize,
}

impl Drop for EndOnClose {
    fn drop(&mut self) {
        let mut places = self.in_progress.0.borrow_mut();
        places.free.push(self.place);
        let read = places.reads[self.place].take();
        // The borrow goes first: the read may be dropped with this
        drop(places);
        drop(read);
    }
}

#[cfg(test)]
#[path = "../test/db/reader.rs"]
mod tests;

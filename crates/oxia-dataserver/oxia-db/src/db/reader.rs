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

//! The readers of a database, and how its close waits for them.

use std::fmt;
use std::rc::{Rc, Weak};

use oxia_proto::io::oxia::proto::v1::ReadRequestView;
use roble::{FileFs, Fs};
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

use super::Gets;
use super::inner::Inner;
use crate::{DatabaseReader, DbError};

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

    /// What the readers share, once every other one is dropped.
    pub(super) async fn into_inner(self) -> Inner<F> {
        let DbReader { mut inner, handle } = self;
        let handles = handle.task_tracker().clone();
        drop(handle);
        // The tracker waits for more handles until it's closed
        handles.close();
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

    fn read<'request>(&self, request: &'request ReadRequestView<'request>) -> Gets<'request, F> {
        Gets::new(self.clone(), request)
    }

    async fn flush(&self) -> Result<(), DbError> {
        self.inner.kv.flush().await
    }
}

#[cfg(test)]
#[path = "../test/db/reader.rs"]
mod tests;

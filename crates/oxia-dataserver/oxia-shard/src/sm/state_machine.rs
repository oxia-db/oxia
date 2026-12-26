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

//! The database of a shard, as the state machine that its log is applied to.

use std::cell::RefCell;
use std::fmt;
use std::io;
use std::ops::Deref;
use std::rc::Rc;

use oxia_async::CancellationToken;
use oxia_db::{Db, DbError};
use roble::Fs;
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

use crate::error::ShardError;
use crate::replica::storage::FlushDatabase;

/// The database of a shard, which the entries of its log are applied to. A clone is
/// another handle on the same database, which closes once each of them is dropped:
/// nothing ever reads a database that is closed, or replaced.
///
/// One task writes to it: the [`Replica`](crate::replica::Replica) of the shard. A
/// leader reads from it for the clients, and sends snapshots of it to the members
/// too far behind its log.
pub(crate) struct StateMachine<F: Fs> {
    inner: Rc<Inner<F>>,
    // Dropped after `inner`: the close waits for it, and is then the last one
    handle: TaskTrackerToken,
}

struct Inner<F: Fs> {
    db: Db<F>,
    /// The context of the streams of the clients, as the one of Go's leader
    /// controller: it outlives a new term, and ends once the shard follows another
    /// leader, or closes.
    streams: RefCell<CancellationToken>,
}

impl<F: Fs> Clone for StateMachine<F> {
    fn clone(&self) -> Self {
        StateMachine {
            inner: Rc::clone(&self.inner),
            handle: self.handle.clone(),
        }
    }
}

impl<F: Fs> Deref for StateMachine<F> {
    type Target = Db<F>;

    fn deref(&self) -> &Db<F> {
        &self.inner.db
    }
}

impl<F: Fs> fmt::Debug for StateMachine<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateMachine")
            .field("handles", &self.handle.task_tracker().len())
            .finish_non_exhaustive()
    }
}

impl<F: Fs + 'static> StateMachine<F> {
    pub(crate) fn new(db: Db<F>) -> Self {
        let streams = RefCell::default();
        StateMachine {
            inner: Rc::new(Inner { db, streams }),
            handle: TaskTracker::new().token(),
        }
    }

    /// Runs `stream`, of a client, until it ends or the streams do.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: the streams ended.
    pub(crate) async fn until_ended<T>(
        &self,
        stream: impl Future<Output = T>,
    ) -> Result<T, ShardError> {
        let streams = self.inner.streams.borrow().clone();
        let ended = streams.run_until_cancelled(stream).await;
        ended.ok_or(ShardError::Closed)
    }

    /// Ends the streams of the clients: another member leads from now on.
    pub(crate) fn end_streams(&self) {
        self.inner.streams.take().cancel();
    }

    /// Flushes the database before the log trims the entries that it applied. The log
    /// holds no handle on it: it closes before the database.
    pub(crate) fn flush_before_trim(&self) -> FlushDatabase {
        let inner = Rc::downgrade(&self.inner);
        let handles = self.handle.task_tracker().clone();
        Rc::new(move || {
            let state_machine = inner.upgrade().map(|inner| StateMachine {
                inner,
                handle: handles.token(),
            });
            Box::pin(async move {
                match state_machine {
                    Some(state_machine) => state_machine.flush().await.map_err(io::Error::other),
                    None => Ok(()),
                }
            })
        })
    }

    /// Ends the streams of the clients, waits until every other handle is dropped,
    /// such as those of the reads in progress, and closes the database, which flushes
    /// it.
    pub(crate) async fn close(self) -> Result<(), DbError> {
        self.into_db().await.close().await
    }

    /// Closes the database, as [`close`](Self::close) does, and removes its files.
    pub(crate) async fn delete(self) -> Result<(), DbError> {
        self.into_db().await.delete().await
    }

    async fn into_db(self) -> Db<F> {
        self.end_streams();
        let StateMachine { inner, handle } = self;
        let handles = handle.task_tracker().clone();
        drop(handle);
        handles.close();
        handles.wait().await;
        let inner = Rc::into_inner(inner);
        inner.expect("a handle drops the database first").db
    }
}

#[cfg(test)]
#[path = "../test/sm/state_machine.rs"]
mod tests;

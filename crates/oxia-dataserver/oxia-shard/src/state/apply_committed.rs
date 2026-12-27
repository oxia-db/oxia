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

//! What applies the committed entries of a shard to its database, in every state with a term, and trims
//! its notifications between two of them.

use std::pin::pin;
use std::rc::Rc;
use std::time::{Instant, SystemTime};

use buffa::MessageView;
use fanwal::Cursor;
use oxia_async::{CancellationToken, Promise, Resolver, Tasks, promise};
use oxia_backoff::backoff::new_back_off;
use oxia_db::{Applied, Database, DatabaseReader, Db, DbReader};
use oxia_metrics::LatencyHistogram;
use oxia_proto::io::oxia::proto::v1::{HashRange, WriteResponse};
use oxia_proto::replication::LogEntryView;
use roble::Fs;
use tokio::sync::{OwnedSemaphorePermit, mpsc};

use crate::context::ShardContext;
use crate::error::ShardError;
use crate::state::leader::quorum::Committed;
use crate::storage::log::{LogReader, WatchedOffset, to_offset};

/// A write whose entry is in the log, and that waits to be applied. Dropped, whoever waits for it hears
/// that it [wasn't](ShardError::EntryNotApplied): their [`Promise`](crate::Promise) says so.
#[derive(Debug)]
pub(crate) struct PendingWrite {
    /// The offset of the entry.
    pub(crate) offset: i64,
    /// When it was proposed, which its latency runs from.
    pub(crate) proposed_at: Instant,
    pub(crate) resolver: Resolver<Result<Committed, ShardError>>,
    /// The room that it takes among those that aren't applied yet, unless it needs none, until it is
    /// finished or dropped.
    pub(crate) _room: Option<OwnedSemaphorePermit>,
}

impl PendingWrite {
    /// Tells whoever waits for it its `result`, and records its `latency`.
    pub(crate) fn finish(
        self,
        latency: &LatencyHistogram,
        result: Result<WriteResponse, ShardError>,
    ) {
        latency.record(self.proposed_at.elapsed());
        let offset = self.offset;
        let result = result.map(|response| Committed { offset, response });
        self.resolver.resolve(result);
    }
}

/// Applies the committed entries of the log of a shard to its database, one at a time and in the
/// order of their offsets: for a new leader up to its last entry, before it serves its clients, and
/// then in an [`ApplyWorker`]. Each state with a term makes its own.
pub(crate) struct Applying<F: Fs, R> {
    shard_ctx: Rc<ShardContext<F, R>>,
    term: i64,
    log: LogReader,
    committed: WatchedOffset,
    /// The hash range of the split child that this member observes the parent for:
    /// it filters the entries of the parent.
    split_hash_range: Option<HashRange>,
    /// The writes of the term, on a leader, once they are durable, in the order of their offsets.
    writes: Option<mpsc::UnboundedReceiver<PendingWrite>>,
    /// The next of them, taken before its entry is applied.
    next_write: Option<PendingWrite>,
    /// At the next entry, once it read one.
    cursor: Option<Cursor>,
}

impl<F: Fs + 'static, R: 'static> Applying<F, R> {
    /// Applies the entries of `log` that are `committed`, after the last one that was applied, in `term`.
    pub(crate) fn new(
        shard_ctx: &Rc<ShardContext<F, R>>,
        term: i64,
        log: &LogReader,
        committed: &WatchedOffset,
    ) -> Self {
        Applying {
            shard_ctx: Rc::clone(shard_ctx),
            term,
            log: log.clone(),
            committed: committed.clone(),
            split_hash_range: None,
            writes: None,
            next_write: None,
            cursor: None,
        }
    }

    /// Filters the entries to `split_hash_range`, if any.
    pub(crate) fn filter(mut self, split_hash_range: Option<HashRange>) -> Self {
        self.split_hash_range = split_hash_range;
        self
    }

    /// Finishes `writes`, as their entries are applied.
    pub(crate) fn finishing(mut self, writes: mpsc::UnboundedReceiver<PendingWrite>) -> Self {
        self.writes = Some(writes);
        self
    }

    /// Applies the entries up to `offset`, which are committed, to `db`, and fails on the first
    /// that doesn't apply.
    pub(crate) async fn apply_up_to(
        &mut self,
        db: &mut Db<F>,
        offset: i64,
    ) -> Result<(), ShardError> {
        while next_offset(db) <= offset {
            self.apply_next(db).await?;
        }
        Ok(())
    }

    /// Applies the entries to `db` as they are committed, and trims its old notifications as that
    /// is due, until `ctx` is cancelled: it then ends after the entry that it applies, or after the
    /// trim, as neither is ever cut, and gives `db` back.
    async fn apply_committed(mut self, ctx: CancellationToken, mut db: Db<F>) -> Db<F> {
        let mut commit = self.committed.subscribe();
        let mut cancelled = pin!(ctx.cancelled());
        // One timer from a trim to the next: the entries between the two only look at it
        let mut next_trim = pin!(oxia_rt::sleep_until(db.next_trim()));
        // From the first failure of an entry until it applies
        let (mut back_off, mut retry_at) = (None, None);
        loop {
            let next = next_offset(&db);
            let next_entry = async {
                if let Some(retry_at) = retry_at {
                    oxia_rt::sleep_until(retry_at).await;
                }
                commit.wait(next).await;
            };
            // Between two entries: here it can end
            tokio::select! {
                biased;
                () = &mut cancelled => break,
                // Ahead of the entries, which may come without a gap
                () = &mut next_trim => {
                    self.trim_notifications(&mut db).await;
                    next_trim.set(oxia_rt::sleep_until(db.next_trim()));
                    continue;
                }
                () = next_entry => {}
            }
            let Err(error) = self.apply_next(&mut db).await else {
                (back_off, retry_at) = (None, None);
                continue;
            };
            // Moving on would apply the next entries without this one: it stays on
            // it, until the database takes it or the role ends
            let waits = back_off.get_or_insert_with(new_back_off);
            let retry_after = waits.next().unwrap_or_default();
            tracing::error!(
                namespace = self.shard_ctx.namespace(),
                shard = self.shard_ctx.id,
                term = self.term,
                offset = next_offset(&db),
                %error,
                ?retry_after,
                "Failed to apply a committed entry, retrying"
            );
            retry_at = Some(Instant::now() + retry_after);
        }
        // The role ended before the entries left were applied: the next leader decides
        let left = self.next_write.take();
        let queued = std::iter::from_fn(|| self.writes.as_mut()?.try_recv().ok());
        for write in left.into_iter().chain(queued) {
            let offset = write.offset;
            let latency = &self.shard_ctx.opened().write_latency;
            write.finish(latency, Err(ShardError::EntryNotApplied { offset }));
        }
        db
    }

    /// Trims the old notifications of `db`. The next trim does what one that fails didn't.
    async fn trim_notifications(&self, db: &mut Db<F>) {
        if let Err(error) = db.trim_notifications(SystemTime::now()).await {
            tracing::warn!(
                namespace = self.shard_ctx.namespace(),
                shard = self.shard_ctx.id,
                %error,
                "Failed to trim notifications"
            );
        }
    }

    /// Applies the next entry to `db`: it is committed, and this member holds it.
    async fn apply_next(&mut self, db: &mut Db<F>) -> Result<(), ShardError> {
        let offset = next_offset(db);
        if self.next_write.is_none() {
            self.next_write = self.writes.as_mut().and_then(|w| w.try_recv().ok());
        }
        let is_awaited = self.next_write.as_ref().is_some_and(|w| w.offset == offset);
        let mut response = is_awaited.then(WriteResponse::default);
        let applied = match self.read_and_apply(db, offset, response.as_mut()).await {
            Ok(applied) => applied,
            Err(error) => {
                // Another cursor, which reads the entry again
                self.cursor = None;
                return Err(error);
            }
        };
        self.log.applied().set(offset);
        if let Some(write) = self.next_write.take_if(|write| write.offset == offset) {
            let result = match applied {
                Applied::Rejected(rejection) => Err(ShardError::WriteRejected(rejection)),
                Applied::Done | Applied::Control(_) => Ok(response.unwrap_or_default()),
            };
            write.finish(&self.shard_ctx.opened().write_latency, result);
        }
        Ok(())
    }

    /// Reads the entry at `offset`, and applies it to `db`. The response of its write goes to
    /// `response`, if someone waits for it.
    async fn read_and_apply(
        &mut self,
        db: &mut Db<F>,
        offset: i64,
        response: Option<&mut WriteResponse>,
    ) -> Result<Applied, ShardError> {
        tracing::debug!(
            namespace = self.shard_ctx.namespace(),
            shard = self.shard_ctx.id,
            offset,
            "Applying a committed entry"
        );
        let cursor = match &mut self.cursor {
            Some(cursor) if to_offset(cursor.offset()) == offset => cursor,
            cursor => cursor.insert(self.log.cursor(offset)?),
        };
        let read = cursor.next().await?.ok_or(fanwal::Error::Closed)?;
        let entry = LogEntryView::decode_view(&read);
        let entry = entry.map_err(|source| ShardError::EntryInvalid { offset, source })?;
        let range = self.split_hash_range.as_ref();
        let applied = db.apply(&entry, range, response).await?;
        if let Applied::Control(checksum) = &applied {
            let entry_crc = read.meta().checksum.unwrap_or_default();
            self.shard_ctx
                .opened()
                .checksum
                .record(i64::from(checksum.0));
            self.shard_ctx
                .opened()
                .wal_checksum
                .record(i64::from(entry_crc));
        }
        Ok(applied)
    }
}

/// The worker of a state that applies the entries as they are committed. It has the database, which it
/// alone changes, until it [stops](Self::stop).
pub(crate) struct ApplyWorker<F: Fs> {
    /// For everyone who reads the database meanwhile.
    pub(crate) reader: DbReader<F>,
    tasks: Tasks,
    /// The database, which it gives back.
    db: Promise<Db<F>>,
}

impl<F: Fs + 'static> ApplyWorker<F> {
    /// Has a task go on with `applying`, on `db`, in the context `ctx`.
    pub(crate) fn new<R: 'static>(
        ctx: CancellationToken,
        applying: Applying<F, R>,
        db: Db<F>,
    ) -> Self {
        let tasks = Tasks::new(ctx);
        let reader = db.reader().clone();
        let (give_back, given_back) = promise();
        let ctx = tasks.ctx().clone();
        tasks.spawn(async move { give_back.resolve(applying.apply_committed(ctx, db).await) });
        ApplyWorker {
            reader,
            tasks,
            db: given_back,
        }
    }

    /// Ends it, after the entry that it applies, if it applies one, and gives the database back. All else
    /// that it has goes with it: its cursor on the log, and the writes that it hasn't finished, which
    /// fail.
    ///
    /// # Panics
    ///
    /// If it panicked: the database went with it.
    pub(crate) async fn stop(self) -> Db<F> {
        self.tasks.close().await;
        let db = self.db.await;
        db.expect("the task that had the database panicked")
    }
}

/// The offset of the next entry to apply to `db`.
fn next_offset<F: Fs>(db: &Db<F>) -> i64 {
    db.reader().applied_offset() + 1
}

#[cfg(test)]
#[path = "../test/state/apply_committed.rs"]
mod tests;

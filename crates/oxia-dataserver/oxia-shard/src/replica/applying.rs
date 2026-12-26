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

//! The apply of the committed entries to the database.

use std::rc::Rc;
use std::time::Instant;

use buffa::MessageView;
use fanwal::Cursor;
use oxia_async::{CancellationToken, Resolver};
use oxia_backoff::backoff::new_back_off;
use oxia_db::{Change, Database, DatabaseReader, Db, Written};
use oxia_proto::io::oxia::proto::v1::{HashRange, WriteResponse};
use oxia_proto::replication::LogEntryView;
use roble::Fs;
use tokio::sync::mpsc;

use super::{Replica, ShardLog, to_offset};
use crate::error::ShardError;
use crate::shard::{Committed, ShardEnv};

/// Who waits for the entry of a proposal to be applied. Dropped, it tells them that the entry
/// wasn't: the term ended before that.
#[derive(Debug)]
pub(crate) struct Answer {
    /// The offset of the entry.
    pub(crate) offset: i64,
    /// When it was proposed, which its write latency runs from.
    proposed_at: Instant,
    /// None once the answer is given.
    resolver: Option<Resolver<Result<Committed, ShardError>>>,
}

impl Answer {
    /// The answer of the proposal made at `proposed_at`, whose entry is at `offset`, to who waits
    /// for the promise of `resolver`.
    pub(crate) fn new(
        offset: i64,
        proposed_at: Instant,
        resolver: Resolver<Result<Committed, ShardError>>,
    ) -> Self {
        Answer {
            offset,
            proposed_at,
            resolver: Some(resolver),
        }
    }

    pub(crate) fn give<F: Fs, R>(
        mut self,
        env: &ShardEnv<F, R>,
        result: Result<WriteResponse, ShardError>,
    ) {
        env.metrics.write_latency.record(self.proposed_at.elapsed());
        let offset = self.offset;
        self.resolve(result.map(|response| Committed { offset, response }));
    }

    fn resolve(&mut self, result: Result<Committed, ShardError>) {
        if let Some(resolver) = self.resolver.take() {
            resolver.resolve(result);
        }
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        let offset = self.offset;
        self.resolve(Err(ShardError::NotApplied { offset }));
    }
}

/// The answers of the durable entries of a term, in the order of their offsets.
pub(crate) type Answers = mpsc::UnboundedReceiver<Answer>;

/// Applies the committed entries of the log of a [`Replica`] to its database, one at a time and
/// in the order of their offsets: a new leader up to its last entry, before it serves its
/// clients, and then the task of the replica. Each role makes its own, and whoever has the database
/// lends it.
pub(crate) struct Applying<F: Fs, R> {
    env: Rc<ShardEnv<F, R>>,
    term: i64,
    log: ShardLog,
    /// The hash range of the split child that this member observes the parent for:
    /// it filters the entries of the parent.
    split_hash_range: Option<HashRange>,
    /// The answers of the proposals of the term, on a leader.
    answers: Option<Answers>,
    /// The next answer, taken before its entry is applied.
    answer: Option<Answer>,
    /// At the next entry, once it read one.
    cursor: Option<Cursor>,
}

impl<F: Fs + 'static, R: 'static> Applying<F, R> {
    /// Applies the log of `replica` to its database, after the last entry that it applied.
    pub(crate) fn new(replica: &Replica<F, R>) -> Self {
        Applying {
            env: Rc::clone(replica.env()),
            term: replica.term().number,
            log: replica.log().clone(),
            split_hash_range: None,
            answers: None,
            answer: None,
            cursor: None,
        }
    }

    /// Filters the entries to `split_hash_range`, if any.
    pub(crate) fn filter(mut self, split_hash_range: Option<HashRange>) -> Self {
        self.split_hash_range = split_hash_range;
        self
    }

    /// Gives `answers`, once their entries are applied.
    pub(crate) fn answering(mut self, answers: Answers) -> Self {
        self.answers = Some(answers);
        self
    }

    /// Applies the entries up to `offset`, which are committed, to `db`, and fails on the first
    /// that doesn't apply.
    pub(super) async fn apply_up_to(
        &mut self,
        db: &mut Db<F>,
        offset: i64,
    ) -> Result<(), ShardError> {
        while next_offset(db) <= offset {
            self.apply_next(db).await?;
        }
        Ok(())
    }

    /// Applies the entries to `db` as they are committed, until `ctx` is cancelled: it then ends
    /// after the entry that it applies, if it applies one, as an apply is never cut, and gives
    /// `db` back.
    pub(super) async fn run(mut self, mut db: Db<F>, ctx: CancellationToken) -> Db<F> {
        let mut commit = self.log.offsets().subscribe();
        // From the first failure of an entry until it applies
        let mut back_off = None;
        loop {
            // Between two entries: here it can end
            let next = u64::try_from(next_offset(&db)).unwrap_or(0);
            if ctx.run_until_cancelled(commit.wait(next)).await.is_none() {
                break;
            }
            let Err(error) = self.apply_next(&mut db).await else {
                back_off = None;
                continue;
            };
            // Moving on would apply the next entries without this one: it stays on
            // it, until the database takes it or the role ends
            let waits = back_off.get_or_insert_with(new_back_off);
            let retry_after = waits.next().unwrap_or_default();
            tracing::error!(
                namespace = self.env.namespace,
                shard = self.env.shard,
                term = self.term,
                offset = next_offset(&db),
                %error,
                ?retry_after,
                "Failed to apply a committed entry, retrying"
            );
            let sleep = oxia_rt::sleep(retry_after);
            if ctx.run_until_cancelled(sleep).await.is_none() {
                break;
            }
        }
        self.leave_answers();
        db
    }

    /// Applies the next entry to `db`: it is committed, and this member holds it.
    async fn apply_next(&mut self, db: &mut Db<F>) -> Result<(), ShardError> {
        let offset = next_offset(db);
        if self.answer.is_none() {
            self.answer = self.answers.as_mut().and_then(|a| a.try_recv().ok());
        }
        let is_awaited = self.answer.as_ref().is_some_and(|a| a.offset == offset);
        let mut response = is_awaited.then(WriteResponse::default);
        let written = match self.read_and_apply(db, offset, response.as_mut()).await {
            Ok(written) => written,
            Err(error) => {
                // Another cursor, which reads the entry again
                self.cursor = None;
                return Err(error);
            }
        };
        self.log.offsets().set_applied(offset);
        if let Some(answer) = self.answer.take_if(|answer| answer.offset == offset) {
            let result = match written {
                Written::Rejected(rejection) => Err(ShardError::WriteRejected(rejection)),
                Written::Done | Written::Control(_) => Ok(response.unwrap_or_default()),
            };
            answer.give(&self.env, result);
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
    ) -> Result<Written, ShardError> {
        tracing::debug!(
            namespace = self.env.namespace,
            shard = self.env.shard,
            offset,
            "Applying a committed entry"
        );
        let cursor = match &mut self.cursor {
            Some(cursor) if to_offset(cursor.offset()) == offset => cursor,
            cursor => cursor.insert(self.log.cursor(offset)?),
        };
        let read = cursor.next().await?.ok_or(fanwal::Error::Closed)?;
        let entry = LogEntryView::decode_view(&read);
        let entry = entry.map_err(|source| ShardError::InvalidEntry { offset, source })?;
        let change = Change::Entry {
            entry: &entry,
            range: self.split_hash_range.as_ref(),
            response,
        };
        let written = db.write(change).await?;
        if let Written::Control(checksum) = &written {
            let entry_crc = read.meta().checksum.unwrap_or_default();
            self.env.metrics.record_checksums(*checksum, entry_crc);
        }
        Ok(written)
    }

    /// The role ended before the entries left were applied: the next leader decides.
    fn leave_answers(&mut self) {
        let left = self.answer.take();
        let mut answers = self.answers.take();
        let queued = std::iter::from_fn(|| answers.as_mut()?.try_recv().ok());
        for answer in left.into_iter().chain(queued) {
            let offset = answer.offset;
            answer.give(&self.env, Err(ShardError::NotApplied { offset }));
        }
    }
}

/// The offset of the next entry to apply to `db`.
fn next_offset<F: Fs>(db: &Db<F>) -> i64 {
    db.reader().applied_offset() + 1
}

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

//! The apply of the committed entries to the state machine.

use std::rc::Rc;
use std::time::Instant;

use buffa::MessageView;
use fanwal::Cursor;
use oxia_async::{CancellationToken, Resolver, Tasks};
use oxia_backoff::backoff::new_back_off;
use oxia_checksum::Checksum;
use oxia_db::DbError;
use oxia_proto::io::oxia::proto::v1::{HashRange, WriteResponse};
use oxia_proto::replication::LogEntryView;
use roble::Fs;
use tokio::sync::mpsc;

use crate::error::{ShardError, StateMachineError, WalError};
use crate::shard::lead::WrapperUpdateCallback;
use crate::shard::{ShardEnv, Storage};
use crate::sm::proposal::Proposal;
use crate::sm::{apply_log_entry, apply_log_entry_with_split_filter};

/// Who waits for the entry of a proposal to be applied.
#[derive(Debug)]
pub(in crate::shard) struct Answer {
    /// The offset of the entry.
    pub(in crate::shard) offset: i64,
    /// When it was proposed, which its write latency runs from.
    pub(in crate::shard) proposed_at: Instant,
    pub(in crate::shard) resolver: Resolver<Result<WriteResponse, ShardError>>,
}

impl Answer {
    pub(in crate::shard) fn give<F: Fs, R>(
        self,
        env: &ShardEnv<F, R>,
        result: Result<WriteResponse, ShardError>,
    ) {
        env.metrics.write_latency.record(self.proposed_at.elapsed());
        self.resolver.resolve(result);
    }
}

/// The answers of the durable entries of a term, in the order of their offsets.
pub(in crate::shard) type Answers = mpsc::UnboundedReceiver<Answer>;

/// Applies the committed entries to the state machine, one at a time and in the
/// order of their offsets, on every member. It is the only writer of the state
/// machine.
///
/// It belongs to one role, and another starts with the next one: the answers that it
/// gives are of the proposals of its term. Closed, it ends after the entry that it
/// applies, if it applies one: an apply is never cut.
#[derive(Debug)]
pub(in crate::shard) struct Local {
    pub(in crate::shard::replica) tasks: Tasks,
}

impl Local {
    /// Starts to apply the entries after the last one that `applying` applied.
    pub(in crate::shard) fn new<F: Fs + 'static, R: 'static>(
        ctx: CancellationToken,
        applying: Applying<F, R>,
    ) -> Local {
        let tasks = Tasks::new(applying.storage.env.runtime.clone(), ctx);
        tasks.spawn(applying.run(tasks.ctx().clone()));
        Local { tasks }
    }
}

/// The state of a [`Local`].
pub(in crate::shard) struct Applying<F: Fs, R> {
    storage: Storage<F, R>,
    /// The hash range of the split child that this member observes the parent for:
    /// it filters the entries of the parent.
    split_hash_range: Option<HashRange>,
    /// The answers of the proposals of the term, on a leader.
    answers: Option<Answers>,
    /// The next answer, taken before its entry is applied.
    answer: Option<Answer>,
    /// The next entry to apply.
    next_offset: i64,
    /// At the next entry, once it read one.
    cursor: Option<Cursor>,
    callback: WrapperUpdateCallback,
    /// The room of the responses of the entries that nobody waits for.
    response: WriteResponse,
}

impl<F: Fs + 'static, R: 'static> Applying<F, R> {
    /// Applies the log of `storage` to its state machine, after the last entry that it
    /// applied.
    pub(in crate::shard) fn new(storage: Storage<F, R>) -> Self {
        Applying {
            next_offset: storage.watches.applied_offset() + 1,
            storage,
            split_hash_range: None,
            answers: None,
            answer: None,
            cursor: None,
            callback: WrapperUpdateCallback::default(),
            response: WriteResponse::default(),
        }
    }

    /// Filters the entries to `split_hash_range`, if any.
    pub(in crate::shard) fn filter(mut self, split_hash_range: Option<HashRange>) -> Self {
        self.split_hash_range = split_hash_range;
        self
    }

    /// Gives `answers`, once their entries are applied.
    pub(in crate::shard) fn answering(mut self, answers: Answers) -> Self {
        self.answers = Some(answers);
        self
    }

    /// Applies the entries up to `offset`, which are committed, and fails on the
    /// first that doesn't apply.
    pub(in crate::shard) async fn apply_up_to(&mut self, offset: i64) -> Result<(), ShardError> {
        while self.next_offset <= offset {
            self.apply_next().await?;
        }
        Ok(())
    }

    async fn run(mut self, ctx: CancellationToken) {
        let env = Rc::clone(&self.storage.env);
        let mut commit = self.storage.watches.subscribe();
        // From the first failure of an entry until it applies
        let mut back_off = None;
        loop {
            // Between two entries: here it can end
            let next = u64::try_from(self.next_offset).unwrap_or(0);
            if ctx.run_until_cancelled(commit.wait(next)).await.is_none() {
                break;
            }
            let Err(error) = self.apply_next().await else {
                back_off = None;
                continue;
            };
            // Moving on would apply the next entries without this one: it stays on
            // it, until the database takes it or the role ends
            let waits = back_off.get_or_insert_with(new_back_off);
            let retry_after = waits.next().unwrap_or_default();
            tracing::error!(
                namespace = env.namespace,
                shard = env.shard,
                term = self.storage.term,
                offset = self.next_offset,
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
    }

    /// Applies the next entry, which is committed, and which this member holds.
    async fn apply_next(&mut self) -> Result<(), ShardError> {
        let offset = self.next_offset;
        if self.answer.is_none() {
            self.answer = self.answers.as_mut().and_then(|a| a.try_recv().ok());
        }
        let response = match self.read_and_apply(offset).await {
            Ok(response) => Ok(response),
            // A rejected request changed nothing, and its entry is applied
            Err(ShardError::Db(error @ DbError::WriteRejected(_))) => Err(error.into()),
            Err(error) => {
                // Another cursor, which reads the entry again
                self.cursor = None;
                return Err(error);
            }
        };
        self.next_offset = offset + 1;
        self.storage.watches.set_applied(offset);
        if let Some(answer) = self.answer.take_if(|answer| answer.offset == offset) {
            answer.give(&self.storage.env, response);
        }
        Ok(())
    }

    /// Reads the entry at `offset`, and applies it.
    async fn read_and_apply(&mut self, offset: i64) -> Result<WriteResponse, ShardError> {
        let position = u64::try_from(offset).unwrap_or(0);
        tracing::debug!(
            namespace = self.storage.env.namespace,
            shard = self.storage.env.shard,
            offset,
            "Applying a committed entry"
        );
        let cursor = match &mut self.cursor {
            Some(cursor) if cursor.offset() == position => cursor,
            cursor => cursor.insert(self.storage.log.cursor(position).map_err(WalError::from)?),
        };
        let read = cursor.next().await.map_err(WalError::from)?;
        let read = read.ok_or(WalError::Log(fanwal::Error::Closed))?;
        let entry = LogEntryView::decode_view(&read).map_err(StateMachineError::InvalidEntry)?;
        if entry.offset != offset {
            // The log refuses such an append; one written before it did may be there
            return Err(WalError::Misplaced {
                expected: entry.offset,
                actual: offset,
            }
            .into());
        }
        let (response, checksum) = if self.answer.as_ref().is_some_and(|a| a.offset == offset) {
            // The caller gets the response, or the reason of the rejection
            let proposal = Proposal::from_log_entry(&entry)?;
            let applied = proposal.apply(&self.storage.sm, &mut self.callback);
            let applied = applied.await?;
            (applied.write_response, applied.checksum)
        } else {
            (
                WriteResponse::default(),
                self.apply_unanswered(&entry).await?,
            )
        };
        if let Some(checksum) = checksum {
            let entry_crc = read.meta().checksum.unwrap_or_default();
            let metrics = &self.storage.env.metrics;
            metrics.record_checksums(checksum, entry_crc);
        }
        Ok(response)
    }

    /// Applies `entry`, that nobody waits for, and returns the checksum that a control
    /// request returns.
    async fn apply_unanswered(
        &mut self,
        entry: &LogEntryView<'_>,
    ) -> Result<Option<Checksum>, StateMachineError> {
        let (db, callback) = (&*self.storage.sm, &mut self.callback);
        let response = &mut self.response;
        // A split child that holds the records of its parent applies its entries whole
        let split_hash_range = self.split_hash_range.as_ref();
        match split_hash_range.filter(|_| db.deferred_split_filter().is_none()) {
            Some(range) => {
                apply_log_entry_with_split_filter(db, entry, callback, range, response).await
            }
            None => apply_log_entry(db, entry, callback, response).await,
        }
    }

    /// The role ended before the entries left were applied: the next leader decides.
    fn leave_answers(&mut self) {
        let left = self.answer.take();
        let mut answers = self.answers.take();
        let queued = std::iter::from_fn(|| answers.as_mut()?.try_recv().ok());
        for answer in left.into_iter().chain(queued) {
            let offset = answer.offset;
            answer.give(&self.storage.env, Err(ShardError::NotApplied { offset }));
        }
    }
}

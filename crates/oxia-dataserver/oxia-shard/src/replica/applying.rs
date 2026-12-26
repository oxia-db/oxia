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
use oxia_db::{Change, Database, Written};
use oxia_proto::io::oxia::proto::v1::{HashRange, WriteResponse};
use oxia_proto::replication::LogEntryView;
use roble::Fs;
use tokio::sync::mpsc;

use super::Storage;
use crate::error::ShardError;
use crate::shard::ShardEnv;

/// Who waits for the entry of a proposal to be applied.
#[derive(Debug)]
pub(crate) struct Answer {
    /// The offset of the entry.
    pub(crate) offset: i64,
    /// When it was proposed, which its write latency runs from.
    pub(crate) proposed_at: Instant,
    pub(crate) resolver: Resolver<Result<WriteResponse, ShardError>>,
}

impl Answer {
    pub(crate) fn give<F: Fs, R>(
        self,
        env: &ShardEnv<F, R>,
        result: Result<WriteResponse, ShardError>,
    ) {
        env.metrics.write_latency.record(self.proposed_at.elapsed());
        self.resolver.resolve(result);
    }
}

/// The answers of the durable entries of a term, in the order of their offsets.
pub(crate) type Answers = mpsc::UnboundedReceiver<Answer>;

/// Applies the committed entries of a [`Storage`], the log to the database, one at a time and
/// in the order of their offsets: a new leader up to its last entry, before it serves its
/// clients, and then the task of a [`Replica`](super::Replica).
pub(crate) struct Applying<F: Fs, R> {
    storage: Storage<F, R>,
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
    /// Applies the log of `storage` to its database, after the last entry that it applied.
    pub(crate) fn new(storage: Storage<F, R>) -> Self {
        Applying {
            storage,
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

    /// Applies the entries up to `offset`, which are committed, and fails on the
    /// first that doesn't apply.
    pub(crate) async fn apply_up_to(&mut self, offset: i64) -> Result<(), ShardError> {
        while self.next_offset() <= offset {
            self.apply_next().await?;
        }
        Ok(())
    }

    /// The log and the database.
    pub(super) fn storage(&self) -> &Storage<F, R> {
        &self.storage
    }

    /// The offset of the next entry to apply.
    fn next_offset(&self) -> i64 {
        self.storage.db.applied_offset() + 1
    }

    /// Applies the entries as they are committed, until `ctx` is cancelled: it then ends after
    /// the entry that it applies, if it applies one, as an apply is never cut.
    pub(super) async fn run(mut self, ctx: CancellationToken) {
        let env = Rc::clone(&self.storage.env);
        let mut commit = self.storage.offsets.subscribe();
        // From the first failure of an entry until it applies
        let mut back_off = None;
        loop {
            // Between two entries: here it can end
            let next = u64::try_from(self.next_offset()).unwrap_or(0);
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
                offset = self.next_offset(),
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
        let offset = self.next_offset();
        if self.answer.is_none() {
            self.answer = self.answers.as_mut().and_then(|a| a.try_recv().ok());
        }
        let is_awaited = self.answer.as_ref().is_some_and(|a| a.offset == offset);
        let mut response = is_awaited.then(WriteResponse::default);
        let written = match self.read_and_apply(offset, response.as_mut()).await {
            Ok(written) => written,
            Err(error) => {
                // Another cursor, which reads the entry again
                self.cursor = None;
                return Err(error);
            }
        };
        self.storage.offsets.set_applied(offset);
        if let Some(answer) = self.answer.take_if(|answer| answer.offset == offset) {
            let result = match written {
                Written::Rejected(rejection) => Err(ShardError::WriteRejected(rejection)),
                Written::Done | Written::Control(_) => Ok(response.unwrap_or_default()),
            };
            answer.give(&self.storage.env, result);
        }
        Ok(())
    }

    /// Reads the entry at `offset`, and has the database apply it. The response of its write goes
    /// to `response`, if someone waits for it.
    async fn read_and_apply(
        &mut self,
        offset: i64,
        response: Option<&mut WriteResponse>,
    ) -> Result<Written, ShardError> {
        let position = u64::try_from(offset).unwrap_or(0);
        tracing::debug!(
            namespace = self.storage.env.namespace,
            shard = self.storage.env.shard,
            offset,
            "Applying a committed entry"
        );
        let cursor = match &mut self.cursor {
            Some(cursor) if cursor.offset() == position => cursor,
            cursor => cursor.insert(self.storage.log.cursor(position)?),
        };
        let read = cursor.next().await?.ok_or(fanwal::Error::Closed)?;
        let entry = LogEntryView::decode_view(&read);
        let entry = entry.map_err(|source| ShardError::InvalidEntry { offset, source })?;
        let change = Change::Entry {
            entry: &entry,
            range: self.split_hash_range.as_ref(),
            response,
        };
        let written = self.storage.db.write(change).await?;
        if let Written::Control(checksum) = &written {
            let entry_crc = read.meta().checksum.unwrap_or_default();
            let metrics = &self.storage.env.metrics;
            metrics.record_checksums(*checksum, entry_crc);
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
            answer.give(&self.storage.env, Err(ShardError::NotApplied { offset }));
        }
    }
}

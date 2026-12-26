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

//! The write: what changes a database, what a change did, and their order.

use std::{fmt, mem};

use buffa::{Message, MessageView};
use oxia_checksum::Checksum;
use oxia_proto::io::oxia::proto::v1::{HashRange, WriteResponse};
use oxia_proto::proto::__buffa::view::oneof::log_entry_value;
use oxia_proto::proto::LogEntryValueView;
use oxia_proto::replication::LogEntryView;
use roble::Fs;

use super::TermConfig;
use super::inner::{Inner, Scratch};
use crate::split::filter::filter_write_request_for_split;
use crate::{DbError, SplitRange};

/// What changes a database.
#[derive(Debug)]
pub enum Change<'a> {
    /// A committed entry of the log: the one after the last applied. It applies the same on every
    /// member, whether it leads or not.
    Entry {
        /// The entry.
        entry: &'a LogEntryView<'a>,
        /// The hash range that the stream of the leader gives a split child, which observes its
        /// parent: the child applies the entry filtered to it. A child filters the entries of its
        /// parent all the same without one, as when it replays its log, by the range that its
        /// [split](Change::Split) recorded; and while it still holds the records of the other
        /// child, it applies them whole, as the parent did.
        range: Option<&'a HashRange>,
        /// Where the response of the write goes, for a client that waits for it: an empty one,
        /// which stays so if the write is rejected, or fails, or if the entry holds none.
        response: Option<&'a mut WriteResponse>,
    },
    /// The term that the shard is fenced in, which isn't in the log. It is durable once written,
    /// and the entries applied from then on record notifications if its configuration says so.
    /// After an error, it is recorded, or not.
    Term {
        /// The term, which is not before the one recorded.
        term: i64,
        /// Its configuration.
        config: &'a TermConfig,
        /// When it was fenced, in milliseconds since the epoch.
        timestamp: u64,
    },
    /// The split of the shard, once the snapshot of the parent is its database: the child keeps
    /// the records of its range. It is durable once written.
    ///
    /// If the term of the parent, which the snapshot records, pins
    /// `FEATURE_SPLIT_DEFERRED_FILTER`, the child holds the other records until its leader proposes
    /// the steps that delete them
    /// ([`is_split_pending`](crate::DatabaseReader::is_split_pending)). Without it, this deletes
    /// them: after an error, some are left, and the same change deletes them.
    Split {
        /// The range of the child.
        range: &'a SplitRange,
        /// When it is written, in milliseconds since the epoch.
        timestamp: u64,
    },
}

/// What a change did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Written {
    /// It is made: the writes of the entry, answered in the response; or the term, or the split,
    /// which answer nothing.
    Done,
    /// The write of the entry was rejected, with no effect, by every member alike: the entry is
    /// applied.
    Rejected(Rejection),
    /// The entry holds a request of the leader: the checksum of the database before it.
    Control(Checksum),
}

/// Why a write request was rejected: for its content, or for the records it
/// applies to, rather than for a failure. Every replica that applies it to
/// the same records rejects it the same way, and retrying it can't succeed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Rejection {
    /// A sequential put can't generate its key, for the reason given. With
    /// `FEATURE_SEQUENCE_KEY_VALIDATION`, it fails the put alone instead.
    InvalidSequentialKey(&'static str),
    /// The write reads the notification batch at `key` as a record, e.g. a
    /// range deletion without an end, with the natural key encoding. Each
    /// replica trims the batches when it wants: the request is only rejected
    /// where some are left.
    InvalidSystemRecord {
        /// The key of the batch.
        key: Vec<u8>,
    },
}

/// What the leader answers the client.
impl fmt::Display for Rejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "write rejected: ")?;
        match self {
            Rejection::InvalidSequentialKey(reason) => {
                write!(f, "invalid sequential key: {reason}")
            }
            Rejection::InvalidSystemRecord { key } => {
                write!(
                    f,
                    "a write reads the notification record {} as a record",
                    key.escape_ascii()
                )
            }
        }
    }
}

impl<F: Fs> Inner<F> {
    /// Makes `change`: see [`Database::write`](crate::Database::write).
    pub(super) async fn write(&self, change: Change<'_>) -> Result<Written, DbError> {
        // The lock is given in the order that it is asked for: so are the changes made
        let scratch = &mut *self.scratch.lock().await;
        match change {
            Change::Entry {
                entry,
                range,
                response,
            } => self.write_entry(entry, range, response, scratch).await,
            Change::Term {
                term,
                config,
                timestamp,
            } => {
                self.record_term(term, config, timestamp, scratch).await?;
                Ok(Written::Done)
            }
            Change::Split { range, timestamp } => {
                self.split(range, timestamp).await?;
                Ok(Written::Done)
            }
        }
    }

    async fn write_entry(
        &self,
        entry: &LogEntryView<'_>,
        range: Option<&HashRange>,
        response: Option<&mut WriteResponse>,
        scratch: &mut Scratch,
    ) -> Result<Written, DbError> {
        let expected = self.applied_offset.get() + 1;
        if entry.offset != expected {
            return Err(DbError::OutOfOrder {
                expected,
                actual: entry.offset,
            });
        }
        let written = if let Some(response) = response {
            self.apply(entry, range, scratch, response).await
        } else {
            let mut response = mem::take(&mut scratch.response);
            let written = self.apply(entry, range, scratch, &mut response).await;
            scratch.response = response;
            written
        };
        let written = written?;
        self.applied_offset.set(expected);
        Ok(written)
    }

    /// Applies the requests of `entry`, whatever its offset, each in a batch of its own, as Go's
    /// `ApplyLogEntry`, and returns what the last one did: a leader appends one per entry. The
    /// writes before one that failed stay.
    pub(crate) async fn apply(
        &self,
        entry: &LogEntryView<'_>,
        range: Option<&HashRange>,
        scratch: &mut Scratch,
        response: &mut WriteResponse,
    ) -> Result<Written, DbError> {
        let (offset, timestamp) = (entry.offset, entry.timestamp);
        let value = LogEntryValueView::decode_view(entry.value);
        let value = value.map_err(|source| DbError::InvalidEntry { offset, source })?;
        let requests = match value.value {
            Some(log_entry_value::Value::Requests(requests)) => requests,
            Some(log_entry_value::Value::ControlRequest(request)) => {
                response.clear();
                let checksum = self
                    .process_control_request(*request, offset, timestamp, scratch)
                    .await?;
                return Ok(Written::Control(checksum));
            }
            None => return Err(DbError::UnknownEntryType),
        };

        let deferred = self.deferred_split_filter();
        let recorded = self.split_filter.get();
        let recorded = recorded.filter(|filter| entry.term <= filter.parent_term);
        let recorded = recorded.map(|filter| filter.hash_range());
        let range = range.filter(|_| deferred.is_none()).or(recorded.as_ref());
        // The entries that the parent wrote, whole, depend on the records of the other child
        let deferred = deferred.filter(|filter| range.is_some() || entry.term > filter.parent_term);
        let mut written = None;
        for mut write in requests.writes {
            if let Some(range) = range {
                write = filter_write_request_for_split(write, range).unwrap_or_default();
            }
            let deferred = deferred.as_deref();
            written = Some(
                self.process_write(write, offset, timestamp, deferred, scratch, response)
                    .await?,
            );
        }
        match written {
            Some(written) => Ok(written),
            None => {
                response.clear();
                self.record_applied(offset, timestamp, &mut scratch.sizes)
                    .await?;
                Ok(Written::Done)
            }
        }
    }
}

#[cfg(test)]
#[path = "../test/db/apply/mod.rs"]
mod tests;

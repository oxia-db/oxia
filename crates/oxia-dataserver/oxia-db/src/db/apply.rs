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

//! The entries of the log: how the database applies each, and what it did.

use std::{fmt, mem};

use buffa::{Message, MessageView};
use oxia_checksum::Checksum;
use oxia_proto::io::oxia::proto::v1::{HashRange, WriteResponse};
use oxia_proto::proto::__buffa::view::oneof::log_entry_value;
use oxia_proto::proto::LogEntryValueView;
use oxia_proto::replication::LogEntryView;
use roble::Fs;

use super::Db;
use crate::DbError;
use crate::split::filter::filter_write_request_for_split;

/// What an entry did, once it is applied: the same on every member.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Applied {
    /// Its writes are made. The response says what each did.
    Done,
    /// Its write was rejected, with no effect.
    Rejected(Rejection),
    /// It holds a request of the leader: the checksum of the database before it.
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

impl<F: Fs> Db<F> {
    /// Applies `entry`, if it is the one after the last applied: see
    /// [`Database::apply`](crate::Database::apply).
    pub(super) async fn apply_in_order(
        &mut self,
        entry: &LogEntryView<'_>,
        range: Option<&HashRange>,
        response: Option<&mut WriteResponse>,
    ) -> Result<Applied, DbError> {
        let expected = self.reader.inner.applied_offset.get() + 1;
        if entry.offset != expected {
            return Err(DbError::OutOfOrder {
                expected,
                actual: entry.offset,
            });
        }
        let applied = if let Some(response) = response {
            self.apply_entry(entry, range, response).await
        } else {
            let mut response = mem::take(&mut self.scratch.response);
            let applied = self.apply_entry(entry, range, &mut response).await;
            self.scratch.response = response;
            applied
        };
        let applied = applied?;
        self.reader.inner.applied_offset.set(expected);
        Ok(applied)
    }

    /// Applies the requests of `entry`, whatever its offset, each in a batch of its own, as Go's
    /// `ApplyLogEntry`, and returns what the last one did: a leader appends one per entry. The
    /// writes before one that failed stay.
    ///
    /// Once the store has a batch, what is in memory follows it without a wait: a call that is
    /// dropped leaves the two alike.
    pub(crate) async fn apply_entry(
        &mut self,
        entry: &LogEntryView<'_>,
        range: Option<&HashRange>,
        response: &mut WriteResponse,
    ) -> Result<Applied, DbError> {
        let (offset, timestamp) = (entry.offset, entry.timestamp);
        let value = LogEntryValueView::decode_view(entry.value);
        let value = value.map_err(|source| DbError::InvalidEntry { offset, source })?;
        let requests = match value.value {
            Some(log_entry_value::Value::Requests(requests)) => requests,
            Some(log_entry_value::Value::ControlRequest(request)) => {
                response.clear();
                let checksum = self
                    .process_control_request(*request, offset, timestamp)
                    .await?;
                return Ok(Applied::Control(checksum));
            }
            None => return Err(DbError::UnknownEntryType),
        };

        let deferred = self.reader.inner.deferred_split_filter();
        let recorded = self.split_filter;
        let recorded = recorded.filter(|filter| entry.term <= filter.parent_term);
        let recorded = recorded.map(|filter| filter.hash_range());
        let range = range.filter(|_| deferred.is_none()).or(recorded.as_ref());
        // The entries that the parent wrote, whole, depend on the records of the other child
        let deferred = deferred.filter(|filter| range.is_some() || entry.term > filter.parent_term);
        let mut applied = None;
        for mut write in requests.writes {
            if let Some(range) = range {
                write = filter_write_request_for_split(write, range).unwrap_or_default();
            }
            let deferred = deferred.as_deref();
            applied = Some(
                self.process_write(write, offset, timestamp, deferred, response)
                    .await?,
            );
        }
        match applied {
            Some(applied) => Ok(applied),
            None => {
                response.clear();
                self.record_applied(offset, timestamp).await?;
                Ok(Applied::Done)
            }
        }
    }
}

#[cfg(test)]
#[path = "../test/db/apply/mod.rs"]
mod tests;

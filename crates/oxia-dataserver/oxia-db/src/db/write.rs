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

//! The writes of a database: the entries of the log, applied one at a time.

use std::fmt;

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

/// What a write did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Written {
    /// The writes of the entry, answered in the response.
    Done,
    /// The write of the entry was rejected, with no effect, by every member alike: the entry is
    /// applied.
    Rejected(Rejection),
    /// A request of the leader: the checksum of the database before it.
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
    /// Applies the requests of `entry`, each in a batch of its own, as Go's `ApplyLogEntry`,
    /// and returns what the last one did: a leader appends one per entry. Its response goes to
    /// `response`, which is empty when there is none to give.
    ///
    /// A split child applies the entries of its parent filtered to its hash range, which its
    /// database recorded, or `range`, which the stream of the leader gives, or as the parent
    /// applied them while it still holds the records of the other child.
    ///
    /// # Errors
    ///
    /// Those of the store, and of an entry that doesn't decode, or that enables a feature that
    /// this binary doesn't support. The writes before the one that failed stay.
    pub async fn apply(
        &self,
        entry: &LogEntryView<'_>,
        range: Option<&HashRange>,
        response: &mut WriteResponse,
    ) -> Result<Written, DbError> {
        let (offset, timestamp) = (entry.offset, entry.timestamp);
        let value = LogEntryValueView::decode_view(entry.value);
        let value = value.map_err(|source| DbError::InvalidEntry { offset, source })?;
        let mut scratch = self.scratch.lock().await;
        let requests = match value.value {
            Some(log_entry_value::Value::Requests(requests)) => requests,
            Some(log_entry_value::Value::ControlRequest(request)) => {
                response.clear();
                let checksum = self
                    .process_control_request(*request, offset, timestamp, &mut scratch)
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
                self.process_write(write, offset, timestamp, deferred, &mut scratch, response)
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

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/db/write.rs"]
pub mod tests;

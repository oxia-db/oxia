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

//! The entries of the log: how the database applies each.

use std::mem;

use buffa::{Message, MessageView};
use oxia_proto::io::oxia::proto::v1::WriteResponse;
use oxia_proto::proto::__buffa::view::oneof::log_entry_value;
use oxia_proto::proto::LogEntryValueView;
use oxia_proto::replication::LogEntryView;
use roble::Fs;

use super::Db;
use crate::DbError;

impl<F: Fs> Db<F> {
    /// Applies `entry`, if it is the one after the last applied: see
    /// [`Database::apply`](crate::Database::apply).
    pub(super) async fn apply_in_order(
        &mut self,
        entry: &LogEntryView<'_>,
        response: Option<&mut WriteResponse>,
    ) -> Result<(), DbError> {
        let expected = self.reader.inner.applied_offset.get() + 1;
        if entry.offset != expected {
            return Err(DbError::OutOfOrder {
                expected,
                actual: entry.offset,
            });
        }
        let applied = if let Some(response) = response {
            self.apply_entry(entry, response).await
        } else {
            let mut response = mem::take(&mut self.scratch.response);
            let applied = self.apply_entry(entry, &mut response).await;
            self.scratch.response = response;
            applied
        };
        applied?;
        self.reader.inner.applied_offset.set(expected);
        Ok(())
    }

    /// Applies the requests of `entry`, whatever its offset, each in a batch of its own, as Go's
    /// `ApplyLogEntry`: a leader appends one per entry. The writes before one that failed stay.
    ///
    /// Once the store has a batch, what is in memory follows it without a wait: a call that is
    /// dropped leaves the two alike.
    pub(crate) async fn apply_entry(
        &mut self,
        entry: &LogEntryView<'_>,
        response: &mut WriteResponse,
    ) -> Result<(), DbError> {
        let (offset, timestamp) = (entry.offset, entry.timestamp);
        let value = LogEntryValueView::decode_view(entry.value);
        let value = value.map_err(|source| DbError::InvalidEntry { offset, source })?;
        let requests = match value.value {
            Some(log_entry_value::Value::Requests(requests)) => requests,
            Some(log_entry_value::Value::ControlRequest(_)) => {
                return Err(DbError::UnsupportedControlRequest);
            }
            None => return Err(DbError::UnknownEntryType),
        };

        if requests.writes.is_empty() {
            response.clear();
            return self.record_applied(offset, timestamp).await;
        }
        for write in requests.writes {
            self.process_write(write, offset, timestamp, response)
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "../test/db/apply/mod.rs"]
mod tests;

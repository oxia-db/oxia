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

use buffa::MessageView;
use oxia_checksum::Checksum;
use oxia_proto::io::oxia::proto::v1::{HashRange, WriteRequestView, WriteResponse};
use oxia_proto::proto::__buffa::view::oneof::log_entry_value;
use oxia_proto::proto::LogEntryValueView;
use oxia_proto::replication::LogEntryView;
use roble::Fs;

use oxia_db::{self as db, Db, UpdateCallback, filter_write_request_for_split};

use crate::error::ShardError;

/// Applies the requests of `entry` to `db`, with `callback`, as Go's
/// `ApplyLogEntry`. A control request returns the checksum that the database
/// returns for it; the writes return `None`. A write that the database
/// rejects is applied all the same, with no effect, as on the leader, which
/// answered the client with the error. `response` is the room of the
/// responses of the writes, which only the leader returns to the clients.
pub async fn apply_log_entry<F: Fs>(
    db: &Db<F>,
    entry: &LogEntryView<'_>,
    callback: &mut impl UpdateCallback,
    response: &mut WriteResponse,
) -> Result<Option<Checksum>, ShardError> {
    // An entry that a split child inherited from its parent is filtered however
    // the child applies it
    if let Some(filter) = db.split_filter()
        && entry.term <= filter.parent_term
    {
        let hash_range = filter.hash_range();
        return apply_log_entry_with_split_filter(db, entry, callback, &hash_range, response).await;
    }
    match decode_value(entry)?.value {
        Some(log_entry_value::Value::ControlRequest(request)) => {
            let checksum = db
                .process_control_request(*request, entry.offset, entry.timestamp, callback)
                .await?;
            Ok(Some(checksum))
        }
        Some(log_entry_value::Value::Requests(requests)) => {
            // A split child that holds all the records of its parent applies the
            // parent's entries as the parent applied them
            let parent_entry = db
                .deferred_split_filter()
                .is_some_and(|filter| entry.term <= filter.parent_term);
            for write in requests.writes {
                let (offset, timestamp) = (entry.offset, entry.timestamp);
                let applied = if parent_entry {
                    db.process_split_parent_write(write, offset, timestamp, callback, response)
                        .await
                } else {
                    db.process_write(write, offset, timestamp, callback, response)
                        .await
                };
                match applied {
                    Ok(()) | Err(db::DbError::WriteRejected(_)) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            Ok(None)
        }
        None => Err(ShardError::UnknownEntryType),
    }
}

/// Applies `entry` as [`apply_log_entry`] does, as Go's
/// `ApplyLogEntryWithSplitFilter`, with each of its write requests filtered to
/// the operations of the keys of `hash_range`: a split child applies so the
/// entries of its parent. A request left without any operation still advances
/// the commit offset.
pub async fn apply_log_entry_with_split_filter<F: Fs>(
    db: &Db<F>,
    entry: &LogEntryView<'_>,
    callback: &mut impl UpdateCallback,
    hash_range: &HashRange,
    response: &mut WriteResponse,
) -> Result<Option<Checksum>, ShardError> {
    match decode_value(entry)?.value {
        Some(log_entry_value::Value::ControlRequest(request)) => {
            let checksum = db
                .process_control_request(*request, entry.offset, entry.timestamp, callback)
                .await?;
            Ok(Some(checksum))
        }
        Some(log_entry_value::Value::Requests(requests)) => {
            for write in requests.writes {
                let shard = write.shard;
                let filtered =
                    filter_write_request_for_split(write, hash_range).unwrap_or(WriteRequestView {
                        shard,
                        ..WriteRequestView::default()
                    });
                let applied = db
                    .process_write(filtered, entry.offset, entry.timestamp, callback, response)
                    .await;
                match applied {
                    Ok(()) | Err(db::DbError::WriteRejected(_)) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            Ok(None)
        }
        None => Err(ShardError::UnknownEntryType),
    }
}

/// The value of `entry`: the requests that it holds.
pub(super) fn decode_value<'a>(
    entry: &LogEntryView<'a>,
) -> Result<LogEntryValueView<'a>, ShardError> {
    let value = LogEntryValueView::decode_view(entry.value);
    value.map_err(|source| ShardError::InvalidEntry {
        offset: entry.offset,
        source,
    })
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
#[path = "../test/sm/apply.rs"]
pub mod tests;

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

//! The application of the entries of the log to the database, as
//! `oxiad/dataserver/controller/statemachine` is in Go: by a follower, and by
//! a server that replays its log.
//!
//! Not ported yet: the proposals of the leader, and the split filters, with
//! which a split child applies the entries of its parent.

use std::fmt;

use buffa::{DecodeError, MessageView};
use oxia_common::crc::Checksum;
use oxia_proto::io::oxia::proto::v1::WriteResponse;
use oxia_proto::proto::__buffa::view::oneof::log_entry_value;
use oxia_proto::proto::LogEntryValueView;
use oxia_proto::replication::LogEntryView;
use roble::Fs;

use crate::db::{self, Db, UpdateCallback};

/// Applies the requests of `entry` to `db`, with `callback`, as Go's
/// `ApplyLogEntry`. A control request returns the checksum that the database
/// returns for it; the writes return `None`. A write that the database
/// rejects is applied all the same, with no effect, as on the leader, which
/// answered the client with the error. `response` is the room of the
/// responses of the writes, which only the leader returns to the clients.
pub async fn apply_log_entry<F: Fs>(
    db: &mut Db<F>,
    entry: &LogEntryView<'_>,
    callback: &mut impl UpdateCallback,
    response: &mut WriteResponse,
) -> Result<Option<Checksum>, Error> {
    let value = LogEntryValueView::decode_view(entry.value).map_err(Error::InvalidEntry)?;
    match value.value {
        Some(log_entry_value::Value::ControlRequest(request)) => {
            let checksum = db
                .process_control_request(*request, entry.offset, entry.timestamp)
                .await?;
            Ok(Some(checksum))
        }
        Some(log_entry_value::Value::Requests(requests)) => {
            for write in requests.writes {
                let applied = db
                    .process_write(write, entry.offset, entry.timestamp, callback, response)
                    .await;
                match applied {
                    Ok(()) | Err(db::Error::WriteRejected(_)) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            Ok(None)
        }
        None => Err(Error::UnknownEntryType),
    }
}

/// Why a log entry doesn't apply.
#[derive(Debug)]
pub enum Error {
    /// The value of the entry doesn't decode.
    InvalidEntry(DecodeError),
    /// The value of the entry holds no request that this version knows.
    UnknownEntryType,
    /// The database failed to apply a request of the entry.
    Db(db::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::InvalidEntry(e) => write!(f, "invalid log entry: {e}"),
            // Go's message
            Error::UnknownEntryType => f.write_str("unknown proposal type"),
            Error::Db(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::InvalidEntry(e) => Some(e),
            Error::UnknownEntryType => None,
            Error::Db(e) => Some(e),
        }
    }
}

impl From<db::Error> for Error {
    fn from(e: db::Error) -> Self {
        Error::Db(e)
    }
}

#[cfg(test)]
mod tests;

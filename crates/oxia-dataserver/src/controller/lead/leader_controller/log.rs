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

//! The leader's log: replaying it into the database, and reading its head.

use std::cell::Cell;
use std::rc::{Rc, Weak};

use buffa::{Message, MessageView};
use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use oxia_proto::proto::{LogEntryValue, WriteRequests};
use oxia_proto::replication::__buffa::view::EntryIdView;
use oxia_proto::replication::{EntryId, LogEntryView};
use roble::Fs;

use super::error::LeaderError;
use super::leader_controller::LeaderController;
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::statemachine::{StateMachineError, apply_log_entry};
use crate::rpc::rpc_provider::ReplicationRpc;
use oxia_db::{Db, DbError, INVALID_TERM};
use oxia_wal::{CommitOffsetProvider, INVALID_OFFSET, Wal, WalError};

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Applies to the database the entries of the log after `commit_offset`,
    /// the last one it applied, as Go's `applyAllEntriesIntoDB`.
    pub(super) async fn apply_all_entries(&self, commit_offset: i64) -> Result<(), LeaderError> {
        let mut reader = self.wal.reader(commit_offset)?;
        let mut buf = Vec::new();
        let mut callback = WrapperUpdateCallback::default();
        let mut response = WriteResponse::default();
        while reader.has_next() {
            let record = reader.read_next(&mut buf).await?;
            let entry = LogEntryView::decode_view(record.payload)
                .map_err(StateMachineError::InvalidEntry)?;
            response.clear();
            let checksum =
                apply_log_entry(&*self.db()?, &entry, &mut callback, &mut response).await?;
            self.applied_offset.set(entry.offset);
            if let Some(checksum) = checksum {
                self.metrics.record_checksums(checksum, record.payload_crc);
            }
        }
        Ok(())
    }

    pub(super) async fn log_state(&self) -> Result<(EntryId, i64), LeaderError> {
        log_state(&self.wal, &*self.db()?).await
    }

    pub(super) async fn last_entry_id(&self) -> Result<EntryId, LeaderError> {
        get_last_entry_id_in_wal(&self.wal).await
    }
}

/// The id of the last entry that the log synced, or the invalid one if it holds
/// none, as Go's `getLastEntryIdInWal`.
pub(super) async fn get_last_entry_id_in_wal<F, E>(wal: &Wal<F>) -> Result<EntryId, E>
where
    F: Fs,
    E: From<WalError> + From<StateMachineError>,
{
    let mut reader = wal.reverse_reader();
    if !reader.has_next() {
        return Ok(EntryId {
            term: INVALID_TERM,
            offset: INVALID_OFFSET,
            ..EntryId::default()
        });
    }
    let mut buf = Vec::new();
    let record = reader.read_next(&mut buf).await?;
    let entry =
        LogEntryView::decode_view(record.payload).map_err(StateMachineError::InvalidEntry)?;
    Ok(EntryId {
        term: entry.term,
        offset: entry.offset,
        ..EntryId::default()
    })
}

/// The head of the log, and the commit offset of the database, as Go's
/// `GetLogState`: with an empty log, the head is at the commit offset, of no
/// term. A follower reports them for its election too.
pub(crate) async fn log_state<F, E>(wal: &Wal<F>, db: &Db<F>) -> Result<(EntryId, i64), E>
where
    F: Fs,
    E: From<WalError> + From<DbError> + From<StateMachineError>,
{
    let commit_offset = db.read_commit_offset().await?;
    let mut head = get_last_entry_id_in_wal::<F, E>(wal).await?;
    if head.offset == INVALID_OFFSET && commit_offset != INVALID_OFFSET {
        head = EntryId {
            term: INVALID_TERM,
            offset: commit_offset,
            ..EntryId::default()
        };
    }
    Ok((head, commit_offset))
}

/// The id of the last entry of `wal` of `term` or an earlier one, or the
/// invalid one if it has none, as Go's `getHighestEntryOfTerm`.
pub(super) async fn get_highest_entry_of_term<F: Fs>(
    wal: &Wal<F>,
    term: i64,
) -> Result<EntryId, LeaderError> {
    let mut reader = wal.reverse_reader();
    let mut buf = Vec::new();
    while reader.has_next() {
        let record = reader.read_next(&mut buf).await?;
        let entry =
            LogEntryView::decode_view(record.payload).map_err(StateMachineError::InvalidEntry)?;
        if entry.term <= term {
            return Ok(EntryId {
                term: entry.term,
                offset: entry.offset,
                ..EntryId::default()
            });
        }
    }
    Ok(invalid_entry_id())
}

/// The id of no entry, as Go's `InvalidEntryId`.
pub(super) fn invalid_entry_id() -> EntryId {
    EntryId {
        term: INVALID_TERM,
        offset: INVALID_OFFSET,
        ..EntryId::default()
    }
}

pub(super) fn entry_id(view: &EntryIdView<'_>) -> EntryId {
    EntryId {
        term: view.term,
        offset: view.offset,
        ..EntryId::default()
    }
}

pub(super) fn entry_id_of(view: Option<&EntryIdView<'_>>) -> EntryId {
    view.map(entry_id).unwrap_or_default()
}

pub(super) fn write_entry_value(request: WriteRequest) -> Vec<u8> {
    LogEntryValue {
        value: WriteRequests {
            writes: vec![request],
            ..WriteRequests::default()
        }
        .into(),
        ..LogEntryValue::default()
    }
    .encode_to_vec()
}

/// What the log asks of its shard: the offset of the last entry applied to
/// the database, which its recovery and its trimming keep the entries after,
/// and the flush of the database, before the trimming removes them.
#[derive(Debug)]
pub(super) struct DbProvider<F: Fs> {
    pub(super) db: Weak<Db<F>>,
    pub(super) applied_offset: Rc<Cell<i64>>,
}

impl<F: Fs> CommitOffsetProvider for DbProvider<F> {
    fn commit_offset(&self) -> i64 {
        self.applied_offset.get()
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        match self.db.upgrade() {
            Some(db) => Ok(db.flush().await?),
            // The shard closed it, after the log
            None => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "../../../test/controller/lead/leader_controller/log.rs"]
mod tests;
